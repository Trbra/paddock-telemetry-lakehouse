import socket
import uuid
import winreg
import psutil


def get_machine_guid():
    path = r"SOFTWARE\Microsoft\Cryptography"

    with winreg.OpenKey(
        winreg.HKEY_LOCAL_MACHINE,
        path,
        0,
        winreg.KEY_READ | winreg.KEY_WOW64_64KEY
    ) as key:
        return winreg.QueryValueEx(key, "MachineGuid")[0]


def get_local_ips():
    addresses = []

    for interface in psutil.net_if_addrs().values():
        for addr in interface:
            if addr.family == socket.AF_INET:
                if not addr.address.startswith("127."):
                    addresses.append(addr.address)

    return sorted(set(addresses))


def get_identity():
    mac = uuid.getnode()

    mac_string = ":".join(
        f"{(mac >> shift) & 0xff:02X}"
        for shift in range(40, -1, -8)
    )

    return {
        "hostname": socket.gethostname(),
        "machine_guid": get_machine_guid(),
        "mac_addresses": [mac_string],
        "local_ips": get_local_ips()
    }