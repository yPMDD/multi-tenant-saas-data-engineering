"""Installe les binaires MinIO Community publiés par conda-forge."""
import hashlib
import io
import sys
import tarfile
import urllib.request
import zipfile
from pathlib import Path

import zstandard


PACKAGES = {
    "amd64": ("linux-64", {
        "minio": ("minio-server-2025.10.15.17.29.55-ha770c72_1", "4de06c59e37080837f9c6c3b40f1eac87c4b8dbf2f693b453de721bbe3354b72"),
        "mc": ("minio-client-2025.08.13.08.35.41-hfc2019e_0", "5dc8fdb7306c97d7243328350cc43b44a7f4e1c08b3d0bf22df18d3adb476c39"),
    }),
    "arm64": ("linux-aarch64", {
        "minio": ("minio-server-2025.10.15.17.29.55-h8af1aa0_1", "84a0516f97e804e69ee536f7fd634a9c1ab3a29ae04e2502c16295bb051b6d2c"),
        "mc": ("minio-client-2025.08.13.08.35.41-h22914b5_0", "b33e40593ab9470507ee4c81fa79da031f896f3f8665c2743f1b8da5c131ca5a"),
    }),
}


platform, packages = PACKAGES[sys.argv[1]]
for binary, (package, checksum) in packages.items():
    url = f"https://conda.anaconda.org/conda-forge/{platform}/{package}.conda"
    with urllib.request.urlopen(url, timeout=120) as response:
        payload = response.read()
    if hashlib.sha256(payload).hexdigest() != checksum:
        raise ValueError(f"Somme SHA-256 incorrecte pour {package}")
    with zipfile.ZipFile(io.BytesIO(payload)) as archive, archive.open(f"pkg-{package}.tar.zst") as compressed:
        with zstandard.ZstdDecompressor().stream_reader(compressed) as stream, tarfile.open(fileobj=stream, mode="r|") as tar:
            for member in tar:
                if member.name == f"bin/{binary}" and member.isfile():
                    target = Path("/usr/local/bin") / binary
                    target.write_bytes(tar.extractfile(member).read())
                    target.chmod(0o755)
                    break
            else:
                raise FileNotFoundError(binary)
