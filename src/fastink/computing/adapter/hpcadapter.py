import os, re, shlex
from pathlib import Path
from datetime import datetime
from fastink.storage import common
from typing import List, Optional, Tuple
from fastink.common.config import get_config
from sqlalchemy.exc import NoResultFound
from fastink.computing.tools.db.db_tools import *
from fastink.computing.cluster.cluster import SLURM_JOB, SubmitMode
from fastink.computing.adapter.strategy import scheduler
from fastink.computing.adapter.baseadapter import SchedulerBase
from fastink.computing.tools.common.utils import (
    sub_command, 
    delete_iptables,
    jobid_sort_key,
    init_job_dir,
    PathChecker,
    parse_sbatch_out_err,
)
from fastink.computing.tools.db.db_tools import get_endtime_info
from fastink.computing.tools.common.failed_jobs import list_failed_jobs, failed_job_query_entry, delete_failed_job
from fastink.computing.tools.common.slurm_states import (
    SLURM_TERMINAL_JOB_STATUSES,
    normalize_slurm_state,
    normalize_slurm_text_field,
)
from fastink.computing.apps import registry as computing_registry
from fastink.computing.job_defaults import (
    normalize_slurm_time_limit,
    seconds_to_slurm_time,
)

from time import time as current_time
import json
from fastink.inkdb.inkredis import redis_connect
from uuid import uuid4

import logging
logger = logging.getLogger("ink.hpcadapter")

@scheduler("slurm")
class HPC_Scheduler(SchedulerBase):
    def __init__(self, uid: int):
        super().__init__(uid)
        self.CLUSTER_TYPE = "slurm"

    def _seconds_to_slurm_time(self, total_seconds: int) -> str:
        return seconds_to_slurm_time(total_seconds)

    def _normalize_slurm_time_limit(self, raw_value: object, fallback: str = "24:00:00") -> str:
        return normalize_slurm_time_limit(raw_value, fallback)
    
    def _get_interactive_job_types(self) -> List[str]:
        """Get the list of interactive job types from config."""
        return list(get_config("jobtype").keys())

    def _get_returnable_job_types(self) -> set[str]:
        return set(self._get_interactive_job_types()) | {"common"}

    def _requested_job_types(
        self,
        req_job_type: Optional[str],
    ) -> Optional[set[str]]:
        if not req_job_type:
            return None

        requested = {
            job_type.strip()
            for job_type in req_job_type.split(",")
            if job_type.strip()
        }

        if not requested or "all" in requested:
            return None

        return requested

    def _should_return_slurm_job_type(
        self,
        job_type: Optional[str],
        requested_job_types: Optional[set[str]],
        returnable_job_types: set[str],
    ) -> bool:
        job_type = (job_type or "").strip()
        if not job_type or job_type not in returnable_job_types:
            return False
        return requested_job_types is None or job_type in requested_job_types
    
    def _need_dedup(self, job_data: SLURM_JOB) -> bool:
        if job_data.submit_mode is SubmitMode.SYNC:
            return False

        # async mode
        interactive_job_types = self._get_interactive_job_types()
        return job_data.job_type in interactive_job_types

    def _hidden_terminal_job_key(self, job_id: str | int) -> str:
        return f"cluster_jobs:hidden:{self.CLUSTER_TYPE}:{self.USERNAME}:{job_id}"

    async def _mark_terminal_job_hidden(self, job_id: str | int) -> None:
        r = redis_connect()
        await r.set(self._hidden_terminal_job_key(job_id), "1")

    async def _is_terminal_job_hidden(self, r, job_id: str | int) -> bool:
        return bool(await r.exists(self._hidden_terminal_job_key(job_id)))

    def _map_sacct_state_to_job_status(self, slurm_state: str) -> str | None:
        return normalize_slurm_state(slurm_state)

    async def _refresh_db_status_for_jobids(self, job_ids: list[str | int]) -> None:
        if not job_ids:
            return

        ids = [str(j).strip() for j in job_ids if str(j).strip()]
        if not ids:
            return

        sacct_cmd = (
            f"sacct -j {','.join(ids)} "
            "--format=JobID,State "
            "-P -X -n"
        )

        try:
            stdout = await sub_command(
                sacct_cmd,
                10,
                "refresh job status from sacct failed",
                "refresh job status from sacct timeout",
            )
        except Exception as e:
            logger.debug(f"refresh_db_status_for_jobids: skip due to sacct error: {e}")
            return

        for line in stdout.decode(errors="ignore").strip().split("\n"):
            if not line:
                continue

            fields = line.split("|")
            if len(fields) < 2:
                continue

            raw_job_id = fields[0].strip()
            slurm_state = fields[1].strip()

            job_id = raw_job_id.split(".", 1)[0]
            mapped_status = self._map_sacct_state_to_job_status(slurm_state)
            if not mapped_status:
                continue

            try:
                _, db_status, _, _ = get_job_info(self.UID, job_id, self.CLUSTER_TYPE)
            except Exception:
                continue

            if db_status != mapped_status:
                update_job_status(self.UID, job_id, mapped_status, self.CLUSTER_TYPE)

    async def _gen_slurm_submit_cmd(
        self, 
        cpu: int, 
        mem: int,
        jobname: str, 
        jobtype: str, 
        jobdir: str, 
        partition: Optional[str],
        account: Optional[str],
        qos: Optional[str],
        ntasks: int = 1,
        nodes: int = 1,
        gpu_num: int = 0,
        gpu_name: Optional[str] = None,
        gpu_type: Optional[str] = None,
        job_script_abs_path: Optional[str] = None,
        job_input_abs_path: Optional[str] = None,
        output_file: Optional[str]= None,
        error_file: Optional[str] = None,
        job_content: Optional[str] = None,
        time: Optional[str] = None,
    ):
        # Same submit-side gate as the HTC paths: a Slurm submission for a job
        # type the user has no permission for is refused before anything is
        # written to the job directory.
        from fastink.computing.apps import registry as _app_registry
        from fastink.computing.tools.common.utils import require_submit_permission_async
        await require_submit_permission_async(_app_registry.try_get(jobtype), self.USERNAME)
        if cpu < 1:
            raise ValueError("CPU must be >=1 .")
        
        if mem < 1:
            raise ValueError("MEM must be >= 1 (MB).")
        
        iptables_jobtype = computing_registry.iptables_jobtypes()

        out_path = str(Path(jobdir) / f"%j.out")
        err_path = str(Path(jobdir) / f"%j.err")

        submit_arguments = None
        if jobtype not in iptables_jobtype:
            pathchk = PathChecker()
            
            if output_file:
                if pathchk.is_directory(output_file):
                    raise ValueError(f"Output file cannot be a directory, current value is {output_file}.")
                elif pathchk.is_absolute_path(output_file):
                    out_path = output_file
                elif pathchk.is_filename_only(output_file) :
                    out_path = str(Path(jobdir) / output_file)
            
            if error_file:    
                if pathchk.is_directory(error_file):
                    raise ValueError(f"Error file cannot be a directory, current value is {error_file}.")
                elif pathchk.is_absolute_path(error_file):
                    err_path = error_file
                elif pathchk.is_filename_only(error_file) :
                    err_path = str(Path(jobdir) / error_file)
        
            if job_script_abs_path:
                if not pathchk.is_existed(job_script_abs_path):
                    raise ValueError(f"Job script path not existed, current value is {job_input_abs_path}.")
                if not pathchk.is_absolute_path(job_script_abs_path):
                    raise ValueError(f"Job script must be an absolute path, current value is {job_script_abs_path}.")
            
            if job_input_abs_path:
                if not pathchk.is_existed(job_input_abs_path):
                    raise ValueError(f"Job input file not existed, current value is {job_input_abs_path}.")
                if not pathchk.is_absolute_path(job_input_abs_path):
                    raise ValueError(f"Job input file must be an absolute path, current value is {job_input_abs_path}")
                if not pathchk.is_file(job_input_abs_path):
                    raise ValueError(f"Job input must be a file, current value is {job_input_abs_path}")
            
        args: List[str] = [
            "sbatch",
            "--parsable",
            f"--output={out_path}",
            f"--error={err_path}",
            f"--nodes={nodes}",
            f"--ntasks={ntasks}",
            f"--cpus-per-task={cpu}",
            f"--mem={mem}M",
            f"--job-name={jobname}",
            f"--wckey={jobtype}",
            f"--chdir={str(jobdir)}",
        ]

        if partition:
            args.append(f"--partition={partition}")
        if account:
            args.append(f"--account={account}")
        if qos:
            args.append(f"--qos={qos}")

        if gpu_num and gpu_num > 0 and gpu_name:
            if gpu_type:
                gres = f"{gpu_name}:{gpu_type}:{gpu_num}"
            else:
                gres = f"{gpu_name}:{gpu_num}"
            args.append(f"--gres={gres}")

        if job_input_abs_path:
            args.append(f"--input={job_input_abs_path}")
            
        # sbatch job_content or job_script_abs_path or prepared job script
        submit_abs_job_script = ""
        has_explicit_time = time is not None and bool(str(time).strip())
        interactive_job_types = self._get_interactive_job_types()
        if jobtype in interactive_job_types:
            if has_explicit_time:
                interactive_job_time_limit = time
            else:
                interactive_job_time_limit = get_config(
                    "computing",
                    "interactive_job_time_limit",
                    fallback="24:00:00",
                )
            normalized_time_limit = self._normalize_slurm_time_limit(
                interactive_job_time_limit,
                fallback="24:00:00",
            )
            args.append(f"--time={normalized_time_limit}")

            executable_dir = get_config("computing", "cluster_scripts")
            # Shared shell.sh at <cluster_scripts>/apps/shell.sh (framework
            # asset colocated with the JobApp abstraction it drives).
            # Per-app run.sh comes from the app registry so plugin-provided
            # apps work too.
            executable = f"{executable_dir}/apps/shell.sh"

            with open(executable, "rb") as file:
                submitfile_content = file.read()
            await common.upload_file(src_data=submitfile_content, dst=f"{jobdir}/shell.sh", username=self.USERNAME, mgm=self.XROOTD_PATH, mode="700")

            from fastink.computing.apps import registry as _computing_registry
            _app = _computing_registry.try_get(jobtype)
            job_script = str(_app.run_script_path()) if _app else f"{executable_dir}/apps/{jobtype}/run.sh"
            with open(job_script, "rb") as file:
                job_script_content = file.read()
            await common.upload_file(src_data=job_script_content, dst=f"{jobdir}/run.sh", username=self.USERNAME, mgm=self.XROOTD_PATH, mode="700")
            from fastink.computing.tools.common.utils import upload_app_extra_files
            await upload_app_extra_files(_app, jobdir, self.USERNAME, self.XROOTD_PATH)
            # Slurm 路径原来不给 shell.sh 任何参数；需要 prepare_submit 注入参数的
            # 应用（inkterm/dsh）在这里生成并拼上，无参数的应用保持原行为。
            # 只对 inkterm 调 prepare_submit：其它 app 的 prepare_submit 可能写文件、
            # 改写参数，Slurm 路径上给它们注入参数属于非预期行为，不能影响既有作业。
            if _app and getattr(_app, "name", "") == "inkterm":
                # uid 只在少数路径上用；不存在于系统的用户（测试替身）按 0 兜底，
                # 不因此让提交路径炸掉。self.UID 在部分实例上也不存在。
                from fastink.computing.tools.common.utils import change_username_to_uid
                try:
                    uid = change_username_to_uid(self.USERNAME)
                except Exception:
                    uid = getattr(self, "UID", 0) or 0
                submit_arguments = await _app.prepare_submit(
                    username=self.USERNAME, uid=uid, job_dir=jobdir, arguments=None,
                    cluster_id=self.CLUSTER_TYPE,
                )
            submit_abs_job_script = f"{jobdir}/shell.sh"
        else:
            if has_explicit_time:
                args.append(f"--time={self._normalize_slurm_time_limit(time)}")
            if job_content:
                timestamp = int(current_time())
                script_file_name = f'inkjob_{self.UID}_{timestamp}.sh'
                submit_abs_job_script = f"{jobdir}/{script_file_name}"
                await common.upload_file(src_data=job_content, dst=submit_abs_job_script, username=self.USERNAME, mgm=self.XROOTD_PATH, mode="700")
                
            elif job_script_abs_path:
                script_file_name = Path(job_script_abs_path).name
                with open(job_script_abs_path, "rb") as file:
                    script_content = file.read()
                submit_abs_job_script = f"{jobdir}/{script_file_name}"
                await common.upload_file(src_data=script_content, dst=submit_abs_job_script, username=self.USERNAME, mgm=self.XROOTD_PATH, mode="700")
            else:
                raise ValueError("Job content or job script cannot both be empty.")
        
        args.append(f"{submit_abs_job_script}")
        if submit_arguments:
            # 顺序必须是 <script> <arg1> <arg2>…：先脚本路径，再是它的参数。
            args.extend(shlex.split(submit_arguments))
        submit_command = shlex.join(args)

        _inner = submit_command.replace("'", "'\"'\"'")
        submit_command = f"sudo -iu {shlex.quote(self.USERNAME)} bash -lc '{_inner}'"

        return submit_command, out_path, err_path
                    
    async def submit_job_sync(self, hpc_job_params: SLURM_JOB) -> dict:
        try:
            job_dir = await init_job_dir(self.USERNAME, hpc_job_params.job_type, cluster_id=self.CLUSTER_TYPE)
            logger.info(f"Init User {self.USERNAME} jobdir {job_dir} finished.")

            submit_cmd, out_path, err_path = await self._gen_slurm_submit_cmd(cpu=hpc_job_params.cpu, 
                                                           mem=hpc_job_params.mem,
                                                           jobname=hpc_job_params.job_name, 
                                                           jobtype=hpc_job_params.job_type,
                                                           jobdir=job_dir,
                                                           partition=hpc_job_params.partition,
                                                           account=hpc_job_params.account,
                                                           qos=hpc_job_params.qos,
                                                           ntasks=hpc_job_params.ntasks,
                                                           nodes=hpc_job_params.nodes,
                                                           gpu_num=hpc_job_params.gpu_num,
                                                           gpu_name=hpc_job_params.gpu_name,
                                                           gpu_type=hpc_job_params.gpu_type,
                                                           job_script_abs_path=hpc_job_params.script_path,
                                                           job_input_abs_path=hpc_job_params.input_path,
                                                           output_file=hpc_job_params.output_file,
                                                           error_file=hpc_job_params.error_file,
                                                           job_content=hpc_job_params.job_script,
                                                           time=hpc_job_params.time)
            logger.info(f"Generate the slurm submit command for  User({self.USERNAME}) finished, cmd: {submit_cmd}")

            # Submit the slurm job.
            stdout = await sub_command(submit_cmd, 30, "submit job failed.", "submit job timeout.")
            logger.info(f"The slurm submit info: {stdout}")

            job_id_line = stdout.decode().strip()
            job_id = job_id_line.split(";", 1)[0]

            logger.info(f"Submit User {self.USERNAME} job {job_id} to cluster.")
            await insert_job_info(self.UID, job_id, out_path, err_path, hpc_job_params.job_type, job_dir, self.CLUSTER_TYPE)
            logger.info(f"Submit job({job_id}) for user({self.USERNAME}) to queue.")

            return {
                "cluster": self.CLUSTER_TYPE,
                "job_id": job_id,
                "job_status": "SUBMITTED"
            }
        
        except Exception as e:
            logger.error(f"Some Wrong in Submit job, the details: {e}")
            raise e

    async def submit_job_async(self, job_data: SLURM_JOB) -> dict:
        """
        Asynchronously submit a Slurm job:
        - Push job parameters into Redis queue
        - Do NOT interact with Slurm directly
        """

        r = redis_connect()
        submit_uuid = str(uuid4())           # submit_uuid for submitting jobs

        cluster = self.CLUSTER_TYPE          # "slurm"
        username = self.USERNAME

        global_queue = f"submitting_jobs:{cluster}"
        user_queue = f"{cluster}_submitting_jobs:{username}"

        # --------------------------------------------------
        # 1. Prevent duplicate submissions (same job_type)
        # --------------------------------------------------
        if self._need_dedup(job_data):
            # Check 1: job already in Redis submitting queue
            raw_jobs = await r.lrange(user_queue, 0, -1)

            for raw in raw_jobs:
                job = json.loads(raw)
                if job.get("job_type") == job_data.job_type:
                    logger.debug(
                        f"SLURM-ASYNC: job {job_data.job_type} already in submitting queue"
                    )
                    return {
                        "cluster": cluster,
                        "submit_uuid": submit_uuid,
                        "job_status": "DUPLICATE",
                        "job_id": None,
                        "error": f"job_type '{job_data.job_type}' already in submitting queue"
                    }

            # Check 2: job of the same type already active in the database
            active_jobs = find_active_jobs(
                self.UID,
                job_data.job_type,
                self.CLUSTER_TYPE,
            )
            if active_jobs:
                await self._refresh_db_status_for_jobids(list(active_jobs.keys()))
                active_jobs = find_active_jobs(
                    self.UID,
                    job_data.job_type,
                    self.CLUSTER_TYPE,
                )
            if active_jobs:
                logger.debug(
                    f"SLURM-ASYNC: job {job_data.job_type} already running in cluster, jobids: {list(active_jobs.keys())}"
                )
                return {
                    "cluster": cluster,
                    "submit_uuid": submit_uuid,
                    "job_status": "DUPLICATE",
                    "job_id": None,
                    "error": f"job_type '{job_data.job_type}' already running in cluster"
                }

        # --------------------------------------------------
        # 2. Build Redis job payload
        # --------------------------------------------------
        submit_payload = {
            "submit_uuid": submit_uuid,
            
            "cluster": cluster,
            "username": username,
            "uid": self.UID,

            # Job identity
            "job_type": job_data.job_type,
            "job_name": job_data.job_name,

            # Resource requirements
            "cpu": job_data.cpu,
            "mem": job_data.mem,
            "gpu_num": job_data.gpu_num,

            # Slurm-specific options
            "partition": job_data.partition,
            "account": job_data.account,
            "qos": job_data.qos,
            "nodes": job_data.nodes,
            "ntasks": job_data.ntasks,
            "gpu_name": job_data.gpu_name,
            "gpu_type": job_data.gpu_type,
            "time": job_data.time,

            # Job content
            "job_script": job_data.job_script,
            "script_path": job_data.script_path,
            "input_path": job_data.input_path,
            "output_file": job_data.output_file,
            "error_file": job_data.error_file,

            # Status marker
            "job_status": "SUBMITTING",
            "submit_mode": "ASYNC",
            "async_submit_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            # Retry policy
            "retry_count": 0,
            "max_retries": int(get_config("crond", "async_submit_retries", fallback=3)),
            "retry_delay_seconds": int(get_config("crond", "retry_delay_seconds", fallback=10)),
        }

        # --------------------------------------------------
        # 3. Push into Redis (atomic)
        # --------------------------------------------------
        async with r.pipeline(transaction=True) as pipe:
            pipe.rpush(global_queue, json.dumps(submit_payload, ensure_ascii=False))
            pipe.rpush(user_queue, json.dumps(submit_payload, ensure_ascii=False))
            
            # NEW: reserve submit_uuid namespace (job_id unknown yet)
            pipe.set(
                f"submit_uuid:{cluster}:{submit_uuid}",
                "",
                ex=86400
            )
            pipe.set(
                f"ink:v3:submit_uuid:{cluster}:{submit_uuid}",
                username,
                ex=86400,
            )
            
            await pipe.execute()

        logger.info(
            f"SLURM-ASYNC: user={username}, jobType={job_data.job_type} "
            f"pushed to redis queue"
        )
        
        return {
            "cluster": "slurm",
            "submit_uuid": submit_uuid,
            "job_status": "SUBMITTING",
            "job_id" : None,
            "query_hint": "use submit_uuid before job_id available"
        }
        
    async def _remove_job_from_queue_by_uuid(
        self,
        queue_key: str,
        submit_uuid: str,
    ) -> bool:
        """
        Safely remove a job from redis list by submit_uuid.
        """
        r = redis_connect()

        raw_jobs = await r.lrange(queue_key, 0, -1)
        for raw in raw_jobs:
            try:
                job = json.loads(raw)
            except Exception:
                continue

            if (
                job.get("submit_uuid") == submit_uuid
                and job.get("username") == self.USERNAME
            ):
                await r.lrem(queue_key, 1, raw)
                return True

        return False
    
    async def submit_job_from_queue(self, job: dict) -> dict:
        """
        Submit a Slurm job from redis queue payload.
        Called ONLY by async worker.
        """
        r = redis_connect()

        cluster = self.CLUSTER_TYPE
        username = job.get("username")
        uid = job.get("uid")
        job_type = job.get("job_type")
        submit_uuid = job.get("submit_uuid")

        cancel_key = f"cancelled_submit_uuid:{cluster}:{username}:{submit_uuid}"

        # If user already cancelled this async request, do not submit to Slurm.
        if submit_uuid and await r.get(cancel_key):
            await self._remove_job_from_queue_by_uuid(
                f"{cluster}_submitting_jobs:{username}", submit_uuid
            )
            logger.info(
                f"submit_job_from_queue: submit_uuid={submit_uuid} already cancelled, skip submission"
            )
            return {
                "cluster": cluster,
                "submit_uuid": submit_uuid,
                "job_status": "CANCELLED",
                "job_id": None,
            }

        try:
            # --------------------------------------------------
            # 1. Prepare job runtime
            # --------------------------------------------------
            job_dir = await init_job_dir(username, job_type, cluster_id=self.CLUSTER_TYPE)

            # --------------------------------------------------
            # 2. Generate sbatch command
            # --------------------------------------------------
            submit_cmd, out_path, err_path = await self._gen_slurm_submit_cmd(
                cpu=job.get("cpu"),
                mem=job.get("mem"),
                jobname=job.get("job_name"),
                jobtype=job_type,
                jobdir=job_dir,
                partition=job.get("partition"),
                account=job.get("account"),
                qos=job.get("qos"),
                ntasks=job.get("ntasks", 1),
                nodes=job.get("nodes", 1),
                gpu_num=job.get("gpu_num", 0),
                gpu_name=job.get("gpu_name"),
                gpu_type=job.get("gpu_type"),
                job_script_abs_path=job.get("script_path"),
                job_input_abs_path=job.get("input_path"),
                output_file=job.get("output_file"),
                error_file=job.get("error_file"),
                job_content=job.get("job_script"),
                time=job.get("time"),
            )

            # Re-check cancellation right before sbatch to avoid submit-after-cancel race.
            if submit_uuid and await r.get(cancel_key):
                await self._remove_job_from_queue_by_uuid(
                    f"{cluster}_submitting_jobs:{username}", submit_uuid
                )
                logger.info(
                    f"submit_job_from_queue: submit_uuid={submit_uuid} cancelled before sbatch, skip"
                )
                return {
                    "cluster": cluster,
                    "submit_uuid": submit_uuid,
                    "job_status": "CANCELLED",
                    "job_id": None,
                }

            # --------------------------------------------------
            # 3. Execute sbatch
            # --------------------------------------------------
            stdout = await sub_command(
                submit_cmd,
                10,
                "submit slurm job failed",
                "submit slurm job timeout",
            )

            job_id_line = stdout.decode().strip()
            job_id = job_id_line.split(";", 1)[0]

            # --------------------------------------------------
            # 4. Persist DB
            # --------------------------------------------------
            await insert_job_info(
                uid,
                job_id,
                out_path,
                err_path,
                job_type,
                job_dir,
                cluster,
            )

            # --------------------------------------------------
            # 5. Persist Redis job index & detail (NEW)
            # --------------------------------------------------
            
            # Redis: 
            # establish uuid → job_id mapping
            await r.set(f"submit_uuid:{cluster}:{submit_uuid}", job_id, ex=86400)
            # establish reversed mapping for job query : job_id -> uuid
            await r.set(
                f"job_id_to_submit_uuid:{cluster}:{job_id}",
                submit_uuid,
                ex=86400
            )

            
            job_key = f"cluster_jobs:{cluster}:{username}:{job_id}"
            idx_key = f"cluster_jobs:{cluster}:{username}:job_ids"
            
            job_detail = {
                "cluster": cluster,
                "job_id": job_id,
                "submit_uuid": submit_uuid,

                "username": username,
                "uid": uid,

                "job_type": job_type,
                "job_name": job.get("job_name"),

                "job_dir": job_dir,
                "out_path": out_path,
                "err_path": err_path,

                "job_status": "SUBMITTED",
                "submit_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "submit_mode": "ASYNC",
            }
            for k in ("cpu", "mem", "gpu_num", "partition", "qos"):
                if k in job:
                    job_detail[k] = job[k] 
            
            async with r.pipeline(transaction=True) as pipe:
                pipe.hset(job_key, mapping=job_detail)
                pipe.sadd(idx_key, job_id)
                
                await pipe.execute()    
                
            # Remove from submitting queues using UUID-based helper
            removed_global = await self._remove_job_from_queue_by_uuid(
                f"submitting_jobs:{cluster}", submit_uuid
            )
            removed_user = await self._remove_job_from_queue_by_uuid(
                f"{cluster}_submitting_jobs:{username}", submit_uuid
            )

            if not removed_global:
                logger.debug(
                    f"submit_uuid={submit_uuid} not found in global submitting queue submitting_jobs:{cluster} "
                    "(maybe already handled by another worker)"
                )

            if not removed_user:
                logger.debug(
                    f"submit_uuid={submit_uuid} not found in user submitting queue {cluster}_submitting_jobs:{username} "
                    "(maybe already handled by another worker)"
                )
                
            logger.info(
                f"SLURM-WORKER: user={username}, jobType={job_type}, job_id={job_id}"
            )

            return {
                "cluster": cluster,
                "submit_uuid": submit_uuid,
                "job_status": "SUBMITTED",
                "job_id" : job_id
            }
            
        except Exception as e:
            logger.error(f"Failed to submit jobs from queue, the details: {e}")
            raise e    

    async def query_job(self, req_job_type: Optional[str] = None):
        """
        Query Slurm jobs using sacct as the source of truth.
        Redis is only used for:
        1) SUBMITTING async jobs
        2) submit_uuid <-> job_id mapping
        """

        job_list = []
        returnable_job_types = self._get_returnable_job_types()
        requested_job_types = self._requested_job_types(req_job_type)

        r = redis_connect()  # NEW: reuse redis connection

        # ======================================================
        # 1. Query Slurm jobs via sacct (authoritative source)
        # ======================================================
        sacct_cmd = (
            f"sacct -u {self.USERNAME} "
            "--format=JobID,Partition,State,Elapsed,NNodes,NodeList,"
            "WCkey,Submit,Start,End,WorkDir,Time,SubmitLine "
            "-P -X -n"
        )

        stdout = await sub_command(
            sacct_cmd,
            10,
            "Query user jobs failed.",
            "Query user jobs timeout."
        )

        lines = stdout.decode().strip().split("\n")

        for line in lines:
            if not line:
                continue

            fields = line.split("|")
            if len(fields) < 13:
                logger.debug("query_job: skip malformed sacct line: %s", line)
                continue

            job_id = fields[0].strip()
            partition = fields[1]
            slurm_state = fields[2]
            job_status = normalize_slurm_state(slurm_state)
            node_list = fields[5]
            job_type = fields[6].strip()

            if not self._should_return_slurm_job_type(
                job_type,
                requested_job_types,
                returnable_job_types,
            ):
                continue
            submit_time = normalize_slurm_text_field(fields[7])
            start_time = normalize_slurm_text_field(fields[8])
            end_time = normalize_slurm_text_field(fields[9])
            submit_time = submit_time.replace("T", " ") if submit_time else ""
            start_time = start_time.replace("T", " ") if start_time else ""
            end_time = end_time.replace("T", " ") if end_time else ""
            workdir = fields[10]
            submit_line = fields[12]

            if await self._is_terminal_job_hidden(r, job_id):
                continue

            # --------------------------------------
            # DB sync (insert if not exists)
            # --------------------------------------
            try:
                job_info = get_job_info_from_db(self.UID, job_id, self.CLUSTER_TYPE)
            except NoResultFound:
                out_path, err_path = parse_sbatch_out_err(submit_line, job_id)
                await insert_job_info(
                    self.UID,
                    job_id,
                    out_path,
                    err_path,
                    job_type,
                    workdir,
                    self.CLUSTER_TYPE,
                )
                job_info = get_job_info_from_db(self.UID, job_id, self.CLUSTER_TYPE)

            if not job_status:
                logger.debug(
                    "query_job: skip unrecognized slurm state job_id=%s raw_state=%s",
                    job_id,
                    slurm_state,
                )
                continue

            slurm_base_state = slurm_state.upper().split()[0]
            job_type_matches = job_info["job_type"] == job_type
            # Pending and configuring jobs can report a predicted start.
            if (
                job_status != "QUEUEING" and slurm_base_state != "CONFIGURING"
                and job_type_matches and start_time and job_info["job_start_time"] is None
            ):
                update_start_time(
                    self.UID, job_id, start_time, self.CLUSTER_TYPE, only_if_missing=True,
                )

            connect_sign = "False"
            # The public RUNNING status also includes transitional states.
            if slurm_base_state == "RUNNING" and job_type_matches:
                connect_sign = await self._probe_job_connection(job_type, job_id, job_info)
            if job_status in SLURM_TERMINAL_JOB_STATUSES:
                if end_time and not get_endtime_info(self.UID, job_id, self.CLUSTER_TYPE):
                    update_end_time(
                        self.UID, job_id, end_time, self.CLUSTER_TYPE
                    )

            if job_info["job_status"] != job_status:
                update_job_status(
                    self.UID, job_id, job_status, self.CLUSTER_TYPE
                )

            # Frontend no longer expects cancelled jobs in the query list.
            if job_status == "CANCELLED":
                continue

            # --------------------------------------
            # NEW: resolve submit_uuid via Redis mapping
            # --------------------------------------
            submit_uuid = ""
            job_async_submit_time = ""
            submit_mode = "SYNC"

            uuid_val = await r.get(
                f"job_id_to_submit_uuid:{self.CLUSTER_TYPE}:{job_id}"
            )
            if uuid_val is None:
                submit_uuid = ""
            elif isinstance(uuid_val, bytes):
                submit_uuid = uuid_val.decode()
            else:
                submit_uuid = uuid_val

            if submit_uuid:
                submit_mode = "ASYNC"
                async_job_key = f"cluster_jobs:{self.CLUSTER_TYPE}:{self.USERNAME}:{job_id}"
                async_submit_val = await r.hget(async_job_key, "submit_time")
                if async_submit_val is None:
                    job_async_submit_time = ""
                elif isinstance(async_submit_val, bytes):
                    job_async_submit_time = async_submit_val.decode()
                else:
                    job_async_submit_time = str(async_submit_val)

            job_list.append(
                {
                    "clusterId": self.CLUSTER_TYPE,
                    "jobId": job_id,
                    "submitUuid": submit_uuid,   # NEW
                    "jobAsyncSubmitTime": job_async_submit_time,
                    "submitMode": submit_mode,
                    "jobPartition": partition,
                    "jobType": job_type,
                    "jobSubmitTime": submit_time,
                    "jobStatus": job_status,
                    "jobStartTime": start_time,
                    "JobNodeList": node_list,
                    "jobtimelimit": fields[11],
                    "connect_sign": connect_sign,
                }
            )

        # ======================================================
        # 2. Append SUBMITTING async jobs from Redis
        # ======================================================
        submitting_key = f"{self.CLUSTER_TYPE}_submitting_jobs:{self.USERNAME}"
        raw_jobs = await r.lrange(submitting_key, 0, -1)

        for raw in raw_jobs:
            try:
                job = json.loads(raw)
            except Exception:
                continue

            job_type = (job.get("job_type") or "").strip()

            if not self._should_return_slurm_job_type(
                job_type,
                requested_job_types,
                returnable_job_types,
            ):
                continue

            job_list.append(
                {
                    "clusterId": self.CLUSTER_TYPE,
                    "jobId": "",
                    "submitUuid": job.get("submit_uuid"),  # NEW
                    "jobAsyncSubmitTime": job.get("async_submit_time", ""),
                    "submitMode": job.get("submit_mode", "ASYNC"),
                    "jobType": job_type,
                    "jobSubmitTime": "",
                    "jobStatus": "SUBMITTING",
                    "jobStartTime": "",
                    "JobNodeList": "",
                    "jobtimelimit": "",
                    "connect_sign": "False",
                }
            )

        # ======================================================
        # 2b. Append recently FAILED submissions (self-expiring 24h
        #     records written by the slurm cron worker after the retry
        #     budget is exhausted).  hold_reason carries a truncated
        #     failure reason; full text via get_joboutput with failId.
        # ======================================================
        for record in await list_failed_jobs(r, self.USERNAME):
            if record.get("clusterId") and record["clusterId"] != self.CLUSTER_TYPE:
                continue
            if not self._should_return_slurm_job_type(
                record.get("jobType"),
                requested_job_types,
                returnable_job_types,
            ):
                continue
            job_list.append(failed_job_query_entry(self.CLUSTER_TYPE, record))

        # ======================================================
        # 3. Sort and return
        # ======================================================
        job_list.sort(key=jobid_sort_key, reverse=True)
        return job_list


    async def cancel_job(self, job_id: Optional[int] = None, submit_uuid: Optional[str] = None):
        r = redis_connect()

        # Failed-submission records use epoch-ms pseudo ids (> 10^12, far
        # above any real Slurm job id).  Deleting one just dismisses the
        # record -- there is no cluster job to scancel.
        if job_id and await delete_failed_job(r, self.USERNAME, job_id):
            logger.debug(f"SLURM-LOG: dismissed failed-submission record {job_id}")
            return {"status": "DELETED", "job_id": job_id}
        # Idempotent dismiss: ids in the pseudo range whose record already
        # expired (24h TTL) are a successful no-op, not a scancel attempt.
        try:
            if job_id is not None and int(job_id) > 10**12:
                logger.debug(f"SLURM-LOG: failed-record {job_id} already expired; no-op")
                return {"status": "DELETED", "job_id": job_id}
        except (TypeError, ValueError):
            pass

        try:
            # ======================================================
            # Case 1: Job already submitted (job_id exists)
            # ======================================================
            if job_id:
                (
                    job_type,
                    job_status,
                    job_iptables_status,
                    job_iptables_clean,
                ) = get_job_info(self.UID, job_id, self.CLUSTER_TYPE)

                # ---- Slurm cancel ----
                if job_status not in ("COMPLETED", "FAILED", "CANCELLED"):
                    cancel_cmd = f"sudo -u {self.USERNAME} scancel {job_id}"
                    await sub_command(cancel_cmd, 10, "scancel err", "scancel timeout")

                # ---- iptables cleanup ----
                iptables_jobtype = computing_registry.iptables_jobtypes()
                if job_type in iptables_jobtype:
                    if job_iptables_status != 0 and job_iptables_clean == 0:
                        delete_iptables(self.UID, job_id, job_iptables_status, self.CLUSTER_TYPE)

                # ---- DB update ----
                update_job_status(self.UID, job_id, "CANCELLED", self.CLUSTER_TYPE)
                end_time = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                update_end_time(self.UID, job_id, end_time, self.CLUSTER_TYPE)

                # ---- Redis update (async submitted job!) ----
                job_key = f"cluster_jobs:{self.USERNAME}:{job_id}"
                if await r.exists(job_key):
                    await r.hset(job_key, mapping={
                        "jobStatus": "CANCELLED",
                        "jobEndTime": end_time,
                    })

                return {"status": "CANCELLED", "job_id": job_id}

            # ======================================================
            # Case 2: Async SUBMITTING (no job_id yet)
            # ======================================================
            if submit_uuid:
                queue_key = f"{self.CLUSTER_TYPE}_submitting_jobs:{self.USERNAME}"
                raw_jobs = await r.lrange(queue_key, 0, -1)

                for raw in raw_jobs:
                    job = json.loads(raw)
                    if job.get("submit_uuid") == submit_uuid:
                        await r.lrem(queue_key, 1, raw)
                        return {"status": "CANCELLED", "submit_uuid": submit_uuid}

                return {"status": "NOT_FOUND"}

            raise ValueError("job_id or submit_uuid required")

        except Exception:
            logger.exception("Cancel job failed")
            raise

    async def cancel_job(
        self,
        *,
        submit_uuid: str | None = None,
        job_id: str | None = None,
    ) -> dict:
        """
        Cancel a job.

        Supports:
        - Async jobs identified by submit_uuid
        - Sync jobs identified by job_id
        Operation is idempotent and safe for concurrent workers.
        """

        if not submit_uuid and not job_id:
            raise ValueError("Either submit_uuid or job_id must be provided")

        r = redis_connect()
        cluster = self.CLUSTER_TYPE
        username = self.USERNAME

        if job_id:
            deleted_failed_record = await delete_failed_job(r, username, job_id)
            if deleted_failed_record:
                logger.debug(
                    "cancel_job: dismissed failed-submission record %s",
                    job_id,
                )
                return {
                    "cluster": cluster,
                    "submit_uuid": submit_uuid,
                    "job_id": str(job_id),
                    "job_status": "DELETED",
                    "hidden": True,
                }

            try:
                if int(job_id) > 10**12:
                    return {
                        "cluster": cluster,
                        "submit_uuid": submit_uuid,
                        "job_id": str(job_id),
                        "job_status": "DELETED",
                        "hidden": True,
                    }
            except (TypeError, ValueError):
                pass

        if submit_uuid:
            # Mark cancellation first to block retry requeue / late submission race.
            await r.set(
                f"cancelled_submit_uuid:{cluster}:{username}:{submit_uuid}",
                "1",
                ex=86400,
            )

        resolved_job_id = None

        # ==================================================
        # 1. Resolve job_id
        # ==================================================

        # 1.1 job_id explicitly provided (SYNC or ASYNC)
        if job_id:
            resolved_job_id = str(job_id)

        # 1.2 async path: resolve job_id from submit_uuid
        elif submit_uuid:
            job_id_from_redis = await r.get(
                f"submit_uuid:{cluster}:{submit_uuid}"
            )
            if job_id_from_redis:
                resolved_job_id = (
                    job_id_from_redis.decode()
                    if isinstance(job_id_from_redis, bytes)
                    else str(job_id_from_redis)
                )

        # ==================================================
        # 2. If job_id is known → cancel Slurm job
        # ==================================================
        if resolved_job_id:
            current_job_status = None
            try:
                _, current_job_status, _, _ = get_job_info(
                    self.UID,
                    resolved_job_id,
                    cluster,
                )
            except NoResultFound:
                # Do not scancel a job this user does not own. In particular,
                # a v2 caller may know another user's submit_uuid.
                raise ValueError("Job not found")

            if current_job_status in SLURM_TERMINAL_JOB_STATUSES:
                await self._mark_terminal_job_hidden(resolved_job_id)
                return {
                    "cluster": cluster,
                    "submit_uuid": submit_uuid,
                    "job_id": resolved_job_id,
                    "job_status": current_job_status,
                    "hidden": True,
                }

            # For non-terminal jobs, attempt scancel and mark hidden after transition

            try:
                await sub_command(
                    f"scancel {resolved_job_id}",
                    5,
                    f"scancel job {resolved_job_id} failed",
                    f"scancel job {resolved_job_id} timeout",
                )
            except Exception as e:
                # Job may already be finished or cancelled
                logger.warning(
                    f"cancel_job: scancel job_id={resolved_job_id} failed "
                    f"or job already ended: {e}"
                )

            # Best-effort DB update (sync & async share this path)
            try:
                update_job_status(
                    self.UID,
                    resolved_job_id,
                    "CANCELLED",
                    cluster,
                )
            except Exception:
                pass

            if submit_uuid:
                await self._remove_job_from_queue_by_uuid(
                    f"submitting_jobs:{cluster}", submit_uuid
                )
                await self._remove_job_from_queue_by_uuid(
                    f"{cluster}_submitting_jobs:{username}", submit_uuid
                )

            return {
                "cluster": cluster,
                "submit_uuid": submit_uuid,
                "job_id": resolved_job_id,
                "job_status": "CANCELLED",
                "hidden": False,
            }

        # ==================================================
        # 3. No job_id → treat as ASYNC SUBMITTING job
        # ==================================================
        # Hidden flag not applicable for SUBMITTING jobs without job_id
        # (Only possible if submit_uuid is provided)
        removed_global = await self._remove_job_from_queue_by_uuid(
            f"submitting_jobs:{cluster}", submit_uuid
        )
        removed_user = await self._remove_job_from_queue_by_uuid(
            f"{cluster}_submitting_jobs:{username}", submit_uuid
        )

        if removed_global or removed_user:
            logger.info(
                f"cancel_job: submit_uuid={submit_uuid} removed from submitting queue"
            )
        else:
            logger.debug(
                f"cancel_job: submit_uuid={submit_uuid} not found in submitting queues "
                "(already cancelled or already submitted)"
            )

        return {
            "cluster": cluster,
            "submit_uuid": submit_uuid,
            "job_id": None,
            "job_status": "CANCELLED",
            "hidden": False,
        }
