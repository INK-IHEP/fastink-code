from fastapi import Header, HTTPException
from fastink.computing.tools.common.utils import sub_command, change_uid_to_username
from fastink.common.logger import logger


async def get_user_assoc(uid):
    try:
        
        username = change_uid_to_username(uid)

        # get association info with sacctmgr command
        command_sacctmgr = f"sacctmgr show assoc where user={username} format=Account,QOS,Partition -P"
        result_sacctmgr = await sub_command(command_sacctmgr, timeoutsec=30, errinfo="sacctmgr err", tminfo="sacctmgr timeout")

        # parse result
        output_lines = result_sacctmgr.decode().strip().split("\n")
        if len(output_lines) < 2:
            raise HTTPException(status_code=404, detail="User info not found")

        # get user info
        user_info = output_lines[1].split("|")
        account, qos, partition = user_info

        return account, qos, partition

    except HTTPException:
        raise
    except Exception as e:
        logger.exception("sacctmgr association lookup failed for uid %s", uid)
        raise HTTPException(
            status_code=502, detail="Association lookup failed"
        ) from e
