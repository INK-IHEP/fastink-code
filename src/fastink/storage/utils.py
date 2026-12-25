#!/usr/bin/env python3

import math, asyncio, datetime, os, re, time, urllib.parse
from dateutil import parser, tz
from fastink.common.config import get_config
from fastink.common.logger import logger
from fastink.routers.status import InkStatus
from enum import Enum
from functools import wraps
from zipfile import ZipFile
from fastapi import Request

mode_maps = ['---','--x','-w-','-wx','r--','r-x','rw-','rwx']

#### Sync and async function timer
def sync_timer(func):
    @wraps(func)
    def wrapper(*args, **kwargs):
        tm_start = time.time()
        result = func(*args, **kwargs)
        tm_elapsed  = time.time() - tm_start
        logger.debug(f"Timer. {func.__name__} cost: {tm_elapsed:.4f} seconds.")
        return result
    return wrapper

def async_timer(func):
    @wraps(func)
    async def wrapper(*args, **kwargs):
        tm_start = time.time()
        result = await func(*args, **kwargs)
        tm_elapsed  = time.time() - tm_start
        logger.debug(f"Timer. {func.__name__} cost: {tm_elapsed:.4f} seconds.")
        return result
    return wrapper

#### init storage parameters
def storage_init():
    mgm_url = get_config("storage", "xrd_host", fallback="")
    if mgm_url[0] == "'" or mgm_url[0] == '"':
        mgm_url = mgm_url[1:-1]
    if mgm_url == "":
        logger.error("mgm_url is EMPTY.")
        raise ValueError("Parameter mgm_url is EMPTY!")
    max_file_size = get_config("storage", "max_file_size")
    krb5_enabled = get_config("common", "krb5_enabled")
    fs_backend = get_config("storage","fs_backend")

    return {
        "mgm_url" : mgm_url,
        "max_file_size" : max_file_size,
        "krb5_enabled" : krb5_enabled,
        "fs_backend" : fs_backend
    }

def unquote_expand_user(dname:str, username:str, url:bool = False):
    unquoted_dname = dname
    while unquoted_dname and (unquoted_dname[0] == "'" or unquoted_dname[0] == '"'):
        unquoted_dname = unquoted_dname[1:-1]
    if not unquoted_dname:
        return unquoted_dname
    if url:
        unquoted_dname = urllib.parse.unquote(unquoted_dname, encoding="utf-8")
    if unquoted_dname[0:2] == "~/" or unquoted_dname == "~":
        unquoted_dname = os.path.expanduser(f"~{username}{unquoted_dname[1:]}")
    return unquoted_dname

DEFAULT_MAX_FILE_SIZE = 2 * 1024 ** 3


#### PathType
class PathType(Enum):
    ### type: dir - 0, file - 1, link - 2, unknown - -1,
    DIR = 0
    FILE = 1
    LINK = 2
    UNKNOWN = -1


class StorageAccessError(OSError):
    """A storage stat failed for a reason other than confirmed absence."""


def _xrd_server_error_identity(stderr):
    identities = []
    for raw_line in (stderr or "").splitlines():
        line = raw_line.strip()
        if not line:
            continue
        if "[ERROR]" in line or "Server responded with an error:" in line:
            match = re.fullmatch(
                r"\[ERROR\]\s+Server responded with an error:\s+\[(\d+)\]\s+.+",
                line,
            )
            if not match or len(re.findall(r"\[\d+\]", line)) != 1:
                return None
            identities.append(int(match.group(1)))
    return identities[0] if len(identities) == 1 else None


#### Permission Check
def path_stat(name, returncode, stdout, stderr, strict=False):
    logger.debug(
        f"Xrdfs. Stat {name}.\nret:{stdout}\nerr:{stderr}\nprocess ret:{returncode}"
    )
    is_exist, path_type = False, PathType.UNKNOWN
    if strict:
        if returncode == 54 and _xrd_server_error_identity(stderr) == 3011:
            return False, PathType.UNKNOWN
        if returncode != 0 or not stdout or not stdout.strip():
            raise StorageAccessError(
                f"Unable to stat {name}: {stderr or f'exit status {returncode}'}"
            )
    if returncode == 54 or returncode !=0 :
        logger.debug(f"Xrdfs. {name}. No such file or directory.")
    elif stdout == "" or stdout is None:
        logger.debug(f"Xrdfs. Path {name} doesn't exist.")
    elif "IsDir" in stdout:
        logger.debug(f"Xrdfs. Path {name} IS A DIRECTORY.")
        is_exist, path_type = True, PathType.DIR
    elif "IsReadable" in stdout:
        logger.debug(f"Xrdfs. Path {name} IS A FILE.")
        is_exist, path_type = True, PathType.FILE
    else:
        logger.debug(f"You may don't have permission to acess {name}.")
        is_exist, path_type = True, PathType.FILE

    return is_exist, path_type

#### Return human-readable filesize
def nice_size(size_bytes:int, raw:bool = False):
    if raw:
        return size_bytes

    """Format the file size in a human-readable format up to TB."""
    if size_bytes == 0:
        return "0B"
    size_name = ("B", "KB", "MB", "GB", "TB")
    i = min(int(math.floor(math.log(size_bytes, 1024))), len(size_name) - 1)
    p = math.pow(1024, i)
    s = size_bytes / p

    # Determine the number of decimal places to display
    if s.is_integer():
        # If the result is an integer, use no decimal places
        return f"{int(s)} {size_name[i]}"
    else:
        # Otherwise, round to two decimal places
        return f"{s:.2f} {size_name[i]}"

_LS_ZONE = re.compile(r"^[+-]\d{4}$")
_LS_ZONE_PREFIX = re.compile(r"^([+-]\d{4})\s+")

def _ls_time(date: str, clock: str, zone: str = "") -> str:
    """xrootd < 6 prints UTC, xrootd 6 prints local time and appends its zone."""
    stamp = parser.parse(f"{date} {clock}")
    if zone:
        stamp = stamp.replace(tzinfo=datetime.datetime.strptime(zone, "%z").tzinfo)
    else:
        stamp = stamp.replace(tzinfo=tz.tzutc())
    return str(stamp.astimezone(tz.tzlocal()).replace(tzinfo=None))

def parse_ls_entry(line: str, dname: str = "", showhidden: bool = False, raw: bool = False):
    """Parse one `xrdfs ls -l` line into a files entry, or None to skip the line.

    Storages that report no owner/group (CVMFS) get a shortened long listing:
    "<mode> <date> <time> <size> <path>", where mode carries only the type char
    and the other-permission triple. xrootd 6 appends a zone to the timestamp in
    both shapes ("<date> <time> <zone>"), so it is optional here.
    """
    if not line or line[0:5] == "total":
        return None

    if len(line) > 4 and line[4] == " ":
        ll = re.split(r"\s+", line, maxsplit=4)
        if len(ll) < 5:
            logger.warning(f"Unrecognized ls line, skipped: {line!r}")
            return None
        mode, date, clock, size, path = ll
        zone = ""
        if _LS_ZONE.match(size):
            # xrootd 6 inserts the zone: "<mode> <date> <time> <zone> <size> <path>"
            zone, size, path = size, *path.split(" ", 1)
        if os.path.basename(path)[0] == "." and not showhidden:
            return None
        return {
            "type": "directory" if mode[0] == "d" else "file",
            "permission": mode,
            "user": "",
            "group": "",
            "size": nice_size(int(size), raw),
            "time": _ls_time(date, clock, zone),
            "path": path,
        }

    if line[0] == "l":
        line = line[:line.index(" -> ")]
    ll = re.split(r"\s+", line, maxsplit=6)
    if len(ll) < 7:
        logger.warning(f"Unrecognized ls line, skipped: {line!r}")
        return None
    zone = ""
    match = _LS_ZONE_PREFIX.match(ll[6])
    if match:
        # xrootd 6 inserts the zone before the path
        zone, ll[6] = match.group(1), ll[6][match.end():]
    if os.path.basename(ll[6])[0] == "." and not showhidden:
        return None

    if ll[0][0] == "l":
        # Resolve the link target type locally, as the listing does not say.
        if os.path.isdir(os.path.join(dname, ll[6])):
            ll[0] = "drwxrwxrwx"
        else:
            ll[0] = "-rwxrwxrwx"

    return {
        "type": "directory" if ll[0][0] == "d" else "file",
        "permission": ll[0],
        "user": ll[1],
        "group": ll[2],
        "size": nice_size(int(ll[3]), raw),
        "time": _ls_time(ll[4], ll[5], zone),
        "path": ll[6],
    }

def mode_map(mode:str) -> str:
    """
    mode: 755 like
    """
    return "".join([mode_maps[int(x)] for x in mode])

#### Aynsc run
async def async_exec(cmd, env = {}, timeout = 60, decode = False, src_data = None):
    if src_data:
        process = await asyncio.create_subprocess_exec(
                *cmd,
                env=env,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE
            )
    else:
        process = await asyncio.create_subprocess_exec(
                *cmd,
                env=env,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE
            )
    try:
        ret, err = await asyncio.wait_for(
            process.communicate(input=src_data), timeout=timeout
        )
    except BaseException:
        process.kill()
        await process.wait()
        raise
    if decode:
        ret, err = ret.decode("utf-8"), err.decode("utf-8")
    
    return process.returncode, ret, err

#### Async shell
async def async_shell(cmd, env = {}, timeout = 60):
    process = await asyncio.create_subprocess_shell(cmd, env=env)
    try:
        ret, err = await asyncio.wait_for(process.communicate(), timeout=timeout)
    except asyncio.TimeoutError:
        logger.error(f"Command {cmd} timeout after {timeout}s..")
        process.kill()
    except Exception as e:
        logger.error(f"Error occurred: {str(e)}")
        process.kill()
    return process.returncode, ret, err

async def gen_empty_zip(name:str) -> bool:
    try:
        with ZipFile(name, 'w') as file:
            pass
        return True
    except Exception as e:
        logger.error(f"Failed to generate empty zipfile {name}. Err:{str(e)}")
        return False

async def extract_param(request: Request, params):
    try:
        body = await request.body().json()
        TargetPath = body['Targetpath']
        mode = body['mpde']
        if body['recursive']:
            recursive = bool(body['recursive'])
    except Exception as e:
        logger.error(f"Failed to extract parameters when mkdir. Err:{str(e)}")
        return {"status": InkStatus.PARAM_ERROR, "msg": f"Failed to extract parameters when mkdir. Err:{str(e)}", "data": None}
