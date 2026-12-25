#! /usr/bin/python3
# FileName      : rootbrowse.py
# Author        : HAN Xiao
# Email         : hanx@ihep.ac.cn
# Date          : Fri Jun 13 14:41:19 2025 CST
# Last modified : Thu Jan 08 15:45:52 2026 CST
# Description   :

from shlex import quote

from fastink.common.config import get_config
from fastink.common.logger import logger
from fastink.service.common import (
    create_krb5_file,
    push_root_script,
    remote_is_exist,
    remote_ssh_connect,
    replace_https,
)


async def access_rootfile(username: str, workdir: str, filename: str, is_private=True):
    logger.info(f"[{username}] try to access the root file {workdir}/{filename}")
    if not filename.endswith(".root"):
        raise Exception(f"Invalid file type: {filename}")

    krb5_enabled = get_config("common", "krb5_enabled")
    krb5_path = None
    ssh = None

    # If krb5 is enabled and the file is private
    # will create a krb5cc file and upload it to the server
    if krb5_enabled and is_private:
        logger.debug(f"krb5: {krb5_enabled}")
        try:
            krb5_path = await create_krb5_file(username)
        except ValueError as e:
            raise Exception(f"Invalid kerberos data: {e}")
        except Exception as e:
            raise Exception(f"Create krb5cc file failed: {e}")

    try:
        RBSCRIPT = get_config(
            "service", "rootbrowse_script", fallback="/dev/shm/start-rootbrowse.sh"
        )
        RBCSCRIPT = get_config(
            "service",
            "rootbrowse_check_script",
            fallback="/dev/shm/check-rootbrowse.sh",
        )
        INKBROWSE_HOST = get_config(
            "service", "service_node", fallback="fastink-rootbrowse"
        ).split(".")[0]

        ssh = remote_ssh_connect()

        if not remote_is_exist(ssh, RBSCRIPT) or not remote_is_exist(ssh, RBCSCRIPT):
            push_root_script(ssh)
            logger.info(f"Shell script {RBSCRIPT}, {RBCSCRIPT} uploaded successfully.")

        target = f"{workdir}/{filename}"
        if krb5_enabled and is_private:
            script = (
                f"export KRB5CCNAME={quote(str(krb5_path))}; "
                f"export INKBROWSE_HOST={quote(str(INKBROWSE_HOST))}; "
                f"/dev/shm/start-rootbrowse.sh {quote(target)}"
            )
        else:
            script = (
                f"export INKBROWSE_HOST={quote(str(INKBROWSE_HOST))}; "
                f"/dev/shm/start-rootbrowse.sh {quote(target)}"
            )
        command = f"sudo -u {quote(username)} sh -c {quote(script)}"
        _, stdout, stderr = ssh.exec_command(command)

        output = stdout.read().decode()
        error = stderr.read().decode()
        logger.debug(f"Run script stdout: {output}")
        logger.debug(f"Run script stderr: {error}")

        # Sometimes error can be ok like aklog error
        # if error or not "http" in output:
        if not "http" in output:
            raise Exception(f"Command execution failed: {error} {output}")

    finally:
        if ssh:
            ssh.close()
        logger.debug("ssh client closed.")

    logger.info(
        f"[{username}] URL of {workdir}/{filename} created successfully. {replace_https(output)}"
    )
    return replace_https(output)
    # return {
    #     "status": "200",
    #     "msg": f"User: {username}, File: {filename}, Path: {workdir}",
    #     "data": {"url": f"{replace_https(output)}"},
    # }
