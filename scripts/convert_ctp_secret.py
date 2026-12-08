"""Convert a Trading Server SOPS CTP file to the recorder's SOPS schema."""

import argparse
import json
import subprocess
import sys
from pathlib import Path
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parents[1]
TARGET = ROOT / "secrets" / "cs34-ctp.json"


def sops(program, *arguments, data=None):
    result = subprocess.run(
        [program, *arguments], cwd=ROOT, input=data, stdout=subprocess.PIPE, stderr=subprocess.PIPE
    )
    if result.returncode:
        raise ValueError(f"SOPS {arguments[0]} failed (exit {result.returncode})")
    return result.stdout


def convert(source):
    def front(key):
        address = source[key]
        return address if urlsplit(address).scheme in {"tcp", "ssl"} else "tcp://" + address

    environment = source.get("柜台环境", "实盘")
    if environment != "实盘":
        raise ValueError("Expected the existing production CTP settings")
    result = {
        "user": source["用户名"],
        "password": source["密码"],
        "broker_id": source["经纪商代码"],
        "td_front": front("交易服务器"),
        "md_front": front("行情服务器"),
        "app_id": source.get("产品名称", ""),
        "auth_code": source.get("授权编码", ""),
        "product_info": source.get("用户产品信息", ""),
        "production": True,
    }
    if any(not result[key] for key in ("user", "password", "broker_id")):
        raise ValueError("Production CTP credentials are incomplete")
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sops", required=True)
    parser.add_argument("--source", required=True, type=Path)
    args = parser.parse_args()
    step = "decrypting the source"
    try:
        document = sops(
            args.sops, "decrypt", "--input-type", "json", "--output-type", "binary",
            str(args.source.resolve()),
        )
        step = "validating the source schema"
        payload = json.dumps(convert(json.loads(document)), ensure_ascii=False).encode("utf-8")
        step = "encrypting for CS34"
        encrypted = sops(
            args.sops, "encrypt", "--input-type", "binary", "--output-type", "json",
            "--filename-override", TARGET.relative_to(ROOT).as_posix(), data=payload,
        )
        step = "verifying the new ciphertext"
        restored = sops(
            args.sops, "decrypt", "--input-type", "json", "--output-type", "binary",
            "--filename-override", TARGET.relative_to(ROOT).as_posix(), data=encrypted,
        )
        if restored != payload:
            raise ValueError("Encrypted credential did not verify")
        step = "saving the new ciphertext"
        TARGET.parent.mkdir(exist_ok=True)
        with TARGET.open("xb") as output:
            output.write(encrypted)
    except (KeyError, OSError, TypeError, ValueError):
        print(
            f"Credential conversion failed while {step}.",
            file=sys.stderr,
        )
        return 1
    print("Created and verified CS34's encrypted CTP settings")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
