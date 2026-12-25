import asyncio
from sqlalchemy.exc import NoResultFound, IntegrityError
from sqlalchemy.orm import Session
from sqlalchemy import select, update, delete, or_
from fastink.database.sqla import models
from fastink.database.sqla.session import read_session, transactional_session
from fastink.common.logger import logger
from fastink.computing.tools.common.slurm_states import SLURM_TERMINAL_JOB_STATUSES
from fastink.computing.tools.gateway.gateway_utils import delete_gateway_iptable
from datetime import datetime, timedelta

async def insert_job_info(
    uid: int,
    jobid: int,
    outpath: str,
    errpath: str,
    job_type: str,
    job_path: str,
    clusterid: int,
):
    """Register a job, upserting on the (jobid, clusterid) unique key.

    Every call site registers a NEW job, so any existing row for the same key
    belongs to a previous, unrelated job (cluster reset or recycled id) and
    is fully reset.  A gateway port left open by that stale row is torn down
    AFTER the DB transaction commits, so a rollback can never delete a rule
    the row still points at, and a slow gateway can never hold the DB
    transaction hostage.

    Async: the blocking SSH teardown runs in a thread so the caller's event
    loop is never stalled, even when the gateway is unreachable.
    """
    stale = None
    for attempt in range(2):
        try:
            stale = _upsert_job_info(
                uid, jobid, outpath, errpath, job_type, job_path, clusterid
            )
            break
        except IntegrityError:
            # Two concurrent FIRST registrations of the same key raced on the
            # snapshot SELECT and both tried to INSERT; the loser hits the
            # unique constraint.  Retry once: the row now exists, so the
            # upsert takes the update path instead of surfacing the error.
            if attempt == 1:
                raise
            logger.warning(
                f"Concurrent first registration for jobid {jobid} ({clusterid}) "
                f"hit JOBID_CLUSTERID_UK; retrying upsert"
            )

    if stale:
        port, old_uid = stale
        try:
            await asyncio.to_thread(delete_gateway_iptable, port)
        except Exception as gw_err:
            # Best-effort: the reset row no longer references the port, so a
            # failure only leaves an orphan rule, recorded here for cleanup.
            logger.error(
                f"delete_gateway_iptable({port}) failed after job_info reset "
                f"for jobid {jobid} (previous owner uid {old_uid}): {gw_err}"
            )


@transactional_session
def _upsert_job_info(
    uid: int,
    jobid: int,
    outpath: str,
    errpath: str,
    job_type: str,
    job_path: str,
    clusterid: int,
    *,
    session: Session
):
    """Do the DB upsert; return (port, old_uid) to tear down later, or None."""
    try:
        existing = session.execute(
            select(models.JobInfo).where(
                models.JobInfo.jobid == jobid,
                models.JobInfo.clusterid == clusterid,
            )
        ).scalar()

        if existing is None:
            job_info = models.JobInfo(
                uid = uid,
                jobid = jobid,
                outpath = outpath,
                errpath = errpath,
                job_type = job_type,
                job_path = job_path,
                clusterid = clusterid
            )
            job_info.save(session=session, flush=True)
            logger.debug(f"Insert User {uid} job info to DB, jobid: {jobid}, output: {outpath}, errpath: {errpath}, jobtype: {job_type}, jobpath: {job_path}, cluster: {clusterid}")
            return None

        # Stale row from a previous job: remember its open gateway port for
        # post-commit teardown, then reset the row for the new job.
        stale = None
        if existing.iptable_status and existing.iptable_clean != 1:
            stale = (existing.iptable_status, existing.uid)
            logger.warning(
                f"Cluster id {jobid} ({clusterid}) reused: will tear down stale "
                f"gateway port {existing.iptable_status} (previous owner uid "
                f"{existing.uid}, status {existing.job_status}) after commit"
            )

        if existing.uid != uid:
            logger.warning(
                f"Cluster id {jobid} ({clusterid}) reused: taking over job_info row "
                f"{existing.id} from uid {existing.uid} for uid {uid}, type {job_type}"
            )
            existing.uid = uid

        existing.outpath = outpath
        existing.errpath = errpath
        existing.job_type = job_type
        existing.job_path = job_path
        existing.job_status = 'SUBMITTED'
        existing.job_start_time = None
        existing.job_end_time = None
        existing.connect_sign = 'False'
        existing.iptable_status = 0
        existing.iptable_clean = 0
        session.flush()
        return stale

    except IntegrityError:
        # Let the unique-constraint violation keep its type so insert_job_info
        # can retry the upsert (concurrent first-registration race); wrapping
        # it into a generic Exception here would make that retry unreachable.
        raise
    except Exception as e:
        raise Exception(f"Insert User({uid}) job info failed: {e}")

@read_session
def get_job_info_from_db(
    uid, 
    jobid, 
    clusterid, 
    *,
    session: Session,
):
    stmt = select(models.JobInfo)
    msg = ''

    if uid:
        stmt = stmt.where(models.JobInfo.uid == uid)
    if jobid:
        stmt = stmt.where(models.JobInfo.jobid == jobid)
    if clusterid:
        stmt = stmt.where(models.JobInfo.clusterid == clusterid)
    try:
        results = session.execute(stmt).scalar()
        results = results.to_dict()
    except AttributeError as e:
        raise NoResultFound
    return results

def get_job_info_field(
    uid, 
    jobid, 
    clusterid,
    *field_names
):

    try:
        results = get_job_info_from_db(uid, jobid, clusterid)
    except NoResultFound:
        raise NoResultFound(f"ERR : No records found for user({uid}), job({jobid}), cluster({clusterid}).")
    
    try:
        field_res = [results[field_name] for field_name in field_names]
    except Exception as e:
        raise Exception(f"ERR : {e.__str__()} for user({uid}), job({jobid}), cluster({clusterid}).")
    
    return tuple(field_res)

def get_out_err_path(
    uid, 
    jobid, 
    clusterid, 
):

    return get_job_info_field(uid, jobid, clusterid, 'outpath', 'errpath')

def get_job_type(
    uid, 
    jobid, 
    clusterid, 
):

    return get_job_info_field(uid, jobid, clusterid, 'job_type')

def get_job_path(
    uid, 
    jobid, 
    clusterid,
):

    return get_job_info_field(uid, jobid, clusterid, 'job_path')
    
def get_job_info(
    uid, 
    jobid, 
    clusterid,
):
    return get_job_info_field(uid, jobid, clusterid, 'job_type', 'job_status', 'iptable_status', 'iptable_clean')

def get_job_connect_info(
    uid, 
    jobid, 
    clusterid,
):
    return get_job_info_field(uid, jobid, clusterid, 'connect_sign')

def get_starttime_info(uid, jobid, clusterid):
    return get_job_info_field(
        uid,
        jobid,
        clusterid,
        'job_start_time'
    )[0]

def get_endtime_info(
    uid,
    jobid,
    clusterid,
):
    return get_job_info_field(uid, jobid, clusterid, 'job_end_time')[0]


def get_job_iptables_status(uid, jobid, clusterid):
    return get_job_info_field(uid, jobid, clusterid, 'iptable_status')

@transactional_session
def update_jobinfo_db(
    uid, 
    jobid,
    clusterid, 
    field_name, 
    field_value, 
    *, 
    only_if_missing: bool = False,
    session: Session,
):

    stmt = update(models.JobInfo)

    if uid:
        stmt = stmt.where(models.JobInfo.uid == uid)
    if jobid:
        stmt = stmt.where(models.JobInfo.jobid == jobid)
    if clusterid:
        stmt = stmt.where(models.JobInfo.clusterid == clusterid)
    if only_if_missing:
        stmt = stmt.where(getattr(models.JobInfo, field_name).is_(None))
    try:
        update_valuse = {field_name:field_value}
        stmt = stmt.values(**update_valuse)
        session.execute(stmt)
        session.flush()
    
    except Exception as e:
        raise Exception(f"ERR : \'{e.__str__()}\' in update for user({uid}), job({jobid}), cluster({clusterid}).")

def update_iptable_status(uid, jobid, iptable_status, clusterid):
    return update_jobinfo_db(uid, jobid, clusterid, 'iptable_status', iptable_status)

def update_iptable_clean(uid, jobid, iptable_clean, clusterid):
    return update_jobinfo_db(uid, jobid, clusterid, 'iptable_clean', iptable_clean)

def update_job_status(uid, jobid, job_status, clusterid):
    return update_jobinfo_db(uid, jobid, clusterid, 'job_status', job_status)

def update_connect_status(uid, jobid, connect_sign, clusterid):
    return update_jobinfo_db(uid, jobid, clusterid, 'connect_sign', connect_sign) 

def update_start_time(uid, jobid, starttime, clusterid, *, only_if_missing=False):
    return update_jobinfo_db(
        uid, jobid, clusterid, 'job_start_time', starttime, only_if_missing=only_if_missing,
    )

def update_end_time(uid, jobid, endtime, clusterid):
    return update_jobinfo_db(uid, jobid, clusterid, 'job_end_time', endtime) 


@read_session
def find_completed_jobs(uid, jobtype, *, session:Session):
    
    job_list = {}
    stmt = select(models.JobInfo)

    if uid:
        stmt = stmt.where(models.JobInfo.uid == uid)
    if jobtype:
        if jobtype == 'all':
            stmt = stmt.where(models.JobInfo.clusterid == 'htcondor')
        else:
            stmt = stmt.where(models.JobInfo.job_type == jobtype)

    stmt = stmt.where(models.JobInfo.job_status.notin_(["COMPLETED", "CANCELED"]))
    
    try:
        results = session.execute(stmt).scalars()
    except Exception as e:
        raise Exception(f"ERR : {e} in find completed jobs for for user({uid})")
    
    for result in results:
        job_list[result.jobid] = [result.job_type, result.iptable_status, result.iptable_clean]
        
    return job_list


@read_session
def find_active_jobs(uid, jobtype, clusterid=None, *, session:Session):
    """
    Find active jobs by excluding terminal states.
    """

    job_list = {}
    stmt = select(models.JobInfo)

    if uid:
        stmt = stmt.where(models.JobInfo.uid == uid)
    if clusterid:
        stmt = stmt.where(models.JobInfo.clusterid == clusterid)

    if jobtype:
        if jobtype == 'all':
            stmt = stmt.where(models.JobInfo.clusterid == 'htcondor')
        else:
            stmt = stmt.where(models.JobInfo.job_type == jobtype)

    stmt = stmt.where(models.JobInfo.job_status.notin_(SLURM_TERMINAL_JOB_STATUSES | {"CANCELED"}))

    try:
        results = session.execute(stmt).scalars()
    except Exception as e:
        raise Exception(f"ERR : {e} in find active jobs for user({uid})")

    for result in results:
        job_list[result.jobid] = [result.job_type, result.iptable_status, result.iptable_clean]

    return job_list


@read_session
def needto_change_status_jobs(*, session:Session):
    
    job_list = {}
    stmt = select(models.JobInfo)
    stmt = stmt.where(models.JobInfo.clusterid == 'htcondor')
    stmt = stmt.where(models.JobInfo.job_status.notin_(["COMPLETED", "CANCELED"]))
    
    try:
        results = session.execute(stmt).scalars()
    except Exception as e:
        raise Exception(f"ERR : {e} in change_status_job func.")
    
    for result in results:
        job_list[result.jobid] = [result.job_type, result.iptable_status, result.iptable_clean]
        
    return job_list


@read_session
def get_jobs_with_null_times(
    *,
    session: Session,
) -> list:

    # 构建查询语句
    stmt = select(models.JobInfo.jobid).where(
        or_(
            models.JobInfo.job_start_time.is_(None),
            models.JobInfo.job_end_time.is_(None)
        )
    )
    
    try:
        # 执行查询并获取所有结果
        results = session.execute(stmt).scalars().all()
        
        # 将结果转换为字典列表
        return results
        
    except Exception as e:
        raise Exception(f"ERR : {e} in get job with null sql func.")


@transactional_session
def delete_jobinfo_by_jobids(jobids, *, session: Session):
    if not jobids:
        return

    stmt = delete(models.JobInfo).where(models.JobInfo.jobid.in_(jobids))
    try:
        result = session.execute(stmt)
        session.flush()
        logger.info(f"delete_jobinfo_by_jobids: deleted {result.rowcount} rows, jobids_count={len(jobids)}")
    except Exception:
        logger.exception(f"delete_jobinfo_by_jobids: failed, jobids_count={len(jobids)}")
        raise
    
@read_session
def get_active_cluster_jobs(
    clusterid: str,
    *,
    session,
):
    """
    Return active or recently finished jobs for reconciliation.
    """

    recent_threshold = datetime.utcnow() - timedelta(days=1)

    stmt = (
        select(
            models.JobInfo.jobid,
            models.JobInfo.uid,
            models.JobInfo.job_status,
        )
        .where(models.JobInfo.clusterid == clusterid)
        .where(
            or_(
                models.JobInfo.job_status.notin_(SLURM_TERMINAL_JOB_STATUSES | {"CANCELED"}),
                models.JobInfo.job_end_time.is_(None),
                models.JobInfo.job_end_time >= recent_threshold,
            )
        )
    )

    results = session.execute(stmt).all()

    return [
        {
            "jobid": row.jobid,
            "uid": row.uid,
            "status": row.job_status,
        }
        for row in results
    ]

@read_session
def job_exists(jobid: str, clusterid: str, *, session: Session) -> bool:
    """
    Check if a job exists in the database.
    """
    stmt = select(models.JobInfo).where(
        models.JobInfo.jobid == jobid,
        models.JobInfo.clusterid == clusterid
    )
    result = session.execute(stmt).first()
    return result is not None
