import paramiko
from fastink.common.config import get_config

def build_gateway_iptable(*args):

    client = paramiko.SSHClient()
    client.set_missing_host_key_policy(paramiko.AutoAddPolicy())

    try:
        GATEWAY_NODE = get_config("computing", "gateway_node")
        private_key = paramiko.RSAKey.from_private_key_file("/root/.ssh/id_rsa")
        client.connect(f"{GATEWAY_NODE}", port=22, username="root", pkey=private_key)

        args_string = ' '.join(args)
        command = f'bash /root/INK/sshd/connect.sh {args_string}'

        stdin, stdout, stderr = client.exec_command(command)

        output = stdout.read().decode()
        error = stderr.read().decode()

        if error:
            raise Exception(f"Build gateway iptable failed, and details: {error}")

        return output
    
    except Exception as e:
        raise e
    
    finally:
        client.close()
    

def delete_gateway_iptable(port):

    GATEWAY_NODE = get_config("computing", "gateway_node")
    client = paramiko.SSHClient()
    client.set_missing_host_key_policy(paramiko.AutoAddPolicy())

    try:
        private_key = paramiko.RSAKey.from_private_key_file("/root/.ssh/id_rsa")
        # Short timeouts: this runs on job-registration paths (often inside an
        # event loop), so an unreachable gateway must fail fast, not hang the
        # caller for the kernel TCP timeout.
        client.connect(f"{GATEWAY_NODE}", port=22, username="root", pkey=private_key,
                       timeout=10, banner_timeout=10, auth_timeout=10)

        command = f'bash /root/INK/sshd/delete_iptables.sh {port}'
        stdin, stdout, stderr = client.exec_command(command, timeout=10)

        output = stdout.read().decode()
        error = stderr.read().decode()

        if error:
            raise Exception(error)

    except Exception as e:
        raise e

    finally:
        client.close()



