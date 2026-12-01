import io
import os
import shutil
import sys
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from zipfile import ZipFile

ROOT = Path(__file__).resolve().parent
DATA = ROOT / "data"
OUT = ROOT / "outputs"


def get_spark(app, **conf):
    from pyspark.sql import SparkSession

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    hadoop = ROOT / ".tools" / "hadoop"
    if (hadoop / "bin").is_dir() and "HADOOP_HOME" not in os.environ:
        os.environ["HADOOP_HOME"] = str(hadoop)
        os.environ["PATH"] = str(hadoop / "bin") + os.pathsep + os.environ["PATH"]

    master = os.getenv("SPARK_MASTER", "local[*]")
    builder = SparkSession.builder.appName(app).master(master)
    if master.startswith("local"):
        builder = (builder.config("spark.driver.host", "127.0.0.1")
                   .config("spark.driver.bindAddress", "127.0.0.1"))
    builder = (builder
               .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "4g"))
               .config("spark.sql.shuffle.partitions", os.getenv("SPARK_PARTITIONS", "16"))
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.python.authenticate.socketTimeout", "1h")
               .config("spark.ui.showConsoleProgress", "false"))
    for key, value in conf.items():
        builder = builder.config(key, value)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


try:
    import truststore
    truststore.inject_into_ssl()
except ImportError:
    pass

MAGIC = {".gz": b"\x1f\x8b", ".zip": b"PK", ".parquet": b"PAR1"}


def is_valid(path, suffix=None):
    magic = MAGIC.get((suffix or Path(path).suffix).lower(), b"")
    with open(path, "rb") as f:
        return f.read(len(magic)) == magic


def download(url, path):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists() and path.stat().st_size > 0:
        if is_valid(path):
            return path
        print(f"{path.name}: файл повреждён (не архив), скачиваю заново")
        path.unlink()
    print(f"Скачиваю {url}")
    part = path.with_name(path.name + ".part")
    try:
        with urlopen(Request(url, headers={"User-Agent": "bigdata-hw"}), timeout=120) as resp, open(part, "wb") as f:
            shutil.copyfileobj(resp, f, length=1 << 20)
    except HTTPError:
        raise
    except OSError as error:
        raise RuntimeError(f"Не удалось скачать файл ({error}). Скачайте его в браузере:\n  {url}\n"
                           f"и сохраните как\n  {path}") from error
    if not is_valid(part, path.suffix):
        head = part.read_bytes()[:200].decode("utf-8", "replace").replace("\n", " ")
        part.unlink()
        raise RuntimeError(f"Вместо архива сервер вернул другое содержимое: {head!r}\n"
                           f"Скачайте файл в браузере:\n  {url}\nи сохраните как\n  {path}")
    part.replace(path)
    return path


def unzip(archive, target, members=None):
    target = Path(target)
    with ZipFile(archive) as zf:
        for info in zf.infolist():
            name = Path(info.filename).name
            if info.is_dir() or "__MACOSX" in info.filename or (members and name not in members):
                continue
            dest = target / name
            if not (dest.exists() and dest.stat().st_size == info.file_size):
                target.mkdir(parents=True, exist_ok=True)
                with zf.open(info) as src, open(dest, "wb") as dst:
                    shutil.copyfileobj(src, dst, length=1 << 20)
    return target


def movielens(name):
    folder = DATA / name
    if not ((folder / "ratings.csv").exists() and (folder / "movies.csv").exists()):
        archive = download(f"https://files.grouplens.org/datasets/movielens/{name}.zip", DATA / f"{name}.zip")
        unzip(archive, folder, {"ratings.csv", "movies.csv"})
    return folder


class HttpRangeFile(io.RawIOBase):
    def __init__(self, url):
        self.url, self.pos = url, 0
        with urlopen(Request(url, method="HEAD"), timeout=60) as resp:
            self.size = int(resp.headers["Content-Length"])

    def readable(self):
        return True

    def seekable(self):
        return True

    def tell(self):
        return self.pos

    def seek(self, offset, whence=io.SEEK_SET):
        self.pos = {io.SEEK_SET: 0, io.SEEK_CUR: self.pos, io.SEEK_END: self.size}[whence] + offset
        return self.pos

    def readinto(self, buffer):
        if self.pos >= self.size or len(buffer) == 0:
            return 0
        end = min(self.pos + len(buffer), self.size) - 1
        request = Request(self.url, headers={"Range": f"bytes={self.pos}-{end}"})
        with urlopen(request, timeout=120) as resp:
            data = resp.read()
        buffer[:len(data)] = data
        self.pos += len(data)
        return len(data)


def open_remote_zip(url):
    return ZipFile(io.BufferedReader(HttpRangeFile(url), buffer_size=8 << 20))
