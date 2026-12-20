import ctypes
import mmap
import time


PHYSICS_MAP = r"Local\acpmf_physics"
GRAPHICS_MAP = r"Local\acpmf_graphics"

FILE_MAP_READ = 0x0004

kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)

OpenFileMappingW = kernel32.OpenFileMappingW
OpenFileMappingW.argtypes = [
    ctypes.c_uint32,
    ctypes.c_bool,
    ctypes.c_wchar_p,
]
OpenFileMappingW.restype = ctypes.c_void_p

CloseHandle = kernel32.CloseHandle
CloseHandle.argtypes = [ctypes.c_void_p]
CloseHandle.restype = ctypes.c_bool


def mapping_exists(name):
    handle = OpenFileMappingW(
        FILE_MAP_READ,
        False,
        name
    )

    if not handle:
        return False

    CloseHandle(handle)
    return True


class SPageFilePhysics(ctypes.Structure):
    _pack_ = 4

    _fields_ = [
        ("packet_id", ctypes.c_int),
        ("gas", ctypes.c_float),
        ("brake", ctypes.c_float),
        ("fuel", ctypes.c_float),
        ("gear", ctypes.c_int),
        ("rpm", ctypes.c_int),
        ("steer_angle", ctypes.c_float),
        ("speed_kmh", ctypes.c_float),
    ]


class ACCSharedMemory:

    def __init__(self):
        self.physics = None
        self.graphics = None

    def connect(self):
        if not mapping_exists(PHYSICS_MAP):
            return False

        if not mapping_exists(GRAPHICS_MAP):
            return False

        try:
            self.physics = mmap.mmap(
                -1,
                ctypes.sizeof(SPageFilePhysics),
                tagname=PHYSICS_MAP,
                access=mmap.ACCESS_READ
            )

            self.graphics = mmap.mmap(
                -1,
                ctypes.sizeof(SPageFileGraphic),
                tagname=GRAPHICS_MAP,
                access=mmap.ACCESS_READ
            )

            return True

        except Exception:
            self.close()
            return False

    def read_physics(self):
        if self.physics is None:
            raise RuntimeError(
                "ACC shared memory is not connected"
            )

        self.physics.seek(0)

        raw = self.physics.read(
            ctypes.sizeof(SPageFilePhysics)
        )

        data = SPageFilePhysics.from_buffer_copy(raw)

        return {
            "packet_id": data.packet_id,
            "throttle": round(data.gas, 4),
            "brake": round(data.brake, 4),
            "fuel_litres": round(data.fuel, 3),
            "gear_raw": data.gear,
            "rpm": data.rpm,
            "steering": round(data.steer_angle, 4),
            "speed_kph": round(data.speed_kmh, 3),
        }

    def read_graphics(self):
        if self.graphics is None:
            raise RuntimeError(
                "ACC graphics shared memory is not connected"
            )

        self.graphics.seek(0)

        raw = self.graphics.read(
            ctypes.sizeof(SPageFileGraphic)
        )

        data = SPageFileGraphic.from_buffer_copy(raw)

        return {
            "packet_id": data.packet_id,
            "status": data.status,
            "session": data.session,
            "completed_laps": data.completed_laps,
            "position": data.position,
            "current_lap_time_ms": data.i_current_time,
            "last_lap_time_ms": data.i_last_time,
            "best_lap_time_ms": data.i_best_time,
            "session_time_left": data.session_time_left,
            "distance_traveled": data.distance_traveled,
            "is_in_pit": bool(data.is_in_pit),
            "sector": data.current_sector_index,
            "last_sector_time_ms": data.last_sector_time,
        }

    def close(self):
        if self.physics is not None:
            self.physics.close()
            self.physics = None
            
        if self.graphics is not None:
            self.graphics.close()
            self.graphics = None

class SPageFileGraphic(ctypes.Structure):
    _pack_ = 4

    _fields_ = [
        ("packet_id", ctypes.c_int),
        ("status", ctypes.c_int),
        ("session", ctypes.c_int),

        ("current_time", ctypes.c_wchar * 15),
        ("last_time", ctypes.c_wchar * 15),
        ("best_time", ctypes.c_wchar * 15),
        ("split", ctypes.c_wchar * 15),

        ("completed_laps", ctypes.c_int),
        ("position", ctypes.c_int),

        ("i_current_time", ctypes.c_int),
        ("i_last_time", ctypes.c_int),
        ("i_best_time", ctypes.c_int),

        ("session_time_left", ctypes.c_float),
        ("distance_traveled", ctypes.c_float),

        ("is_in_pit", ctypes.c_int),
        ("current_sector_index", ctypes.c_int),
        ("last_sector_time", ctypes.c_int),
    ]


if __name__ == "__main__":
    acc = ACCSharedMemory()

    if not acc.connect():
        print("ACC shared memory unavailable")
        raise SystemExit(1)

    print("ACC shared memory connected")

    try:
        while True:
            print("PHYSICS:", acc.read_physics())
            print("GRAPHICS:", acc.read_graphics())
            print()

            time.sleep(1)

    except KeyboardInterrupt:
        pass

    finally:
        acc.close()
