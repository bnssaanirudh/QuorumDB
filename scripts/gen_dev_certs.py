#!/usr/bin/env python3
"""Generate ephemeral local development mTLS certificates and RBAC tokens for QuorumDB.

Outputs are placed in gitignored paths (e.g. `infra/certs/` and `infra/.env`).
Requires `openssl` CLI on PATH. Never commit generated private keys or `.env` files.
"""

from __future__ import annotations

import argparse
from pathlib import Path
import secrets
import shutil
import subprocess
import sys


def run_openssl(args: list[str]) -> None:
    proc = subprocess.run(
        ["openssl", *args],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"openssl {' '.join(args)} failed:\n{proc.stderr}")


def write_ext_file(path: Path, sans: list[str]) -> None:
    lines = [
        "[v3_req]",
        "basicConstraints = CA:FALSE",
        "keyUsage = critical, digitalSignature, keyEncipherment",
        "extendedKeyUsage = serverAuth, clientAuth",
        "subjectAltName = @alt_names",
        "[alt_names]",
    ]
    dns_idx = 1
    ip_idx = 1
    for entry in sans:
        if entry.replace(".", "").isdigit():
            lines.append(f"IP.{ip_idx} = {entry}")
            ip_idx += 1
        else:
            lines.append(f"DNS.{dns_idx} = {entry}")
            dns_idx += 1
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def gen_leaf(
    out_dir: Path,
    name: str,
    cn: str,
    sans: list[str],
    ca_cert: Path,
    ca_key: Path,
    days: int,
) -> None:
    key = out_dir / f"{name}.key.pem"
    csr = out_dir / f"{name}.csr.pem"
    ext = out_dir / f"{name}.ext.cnf"
    crt = out_dir / f"{name}.crt.pem"

    run_openssl(["ecparam", "-name", "prime256v1", "-genkey", "-noout", "-out", str(key)])
    run_openssl(["req", "-new", "-key", str(key), "-subj", f"/CN={cn}", "-out", str(csr)])
    write_ext_file(ext, sans)
    run_openssl([
        "x509", "-req", "-in", str(csr),
        "-CA", str(ca_cert), "-CAkey", str(ca_key), "-CAcreateserial",
        "-out", str(crt), "-days", str(days), "-sha256",
        "-extfile", str(ext), "-extensions", "v3_req",
    ])
    csr.unlink(missing_ok=True)
    ext.unlink(missing_ok=True)
    # 0644/0644 on dev mount allows container UID 10001 read-only mount when local UID differs.
    # For single-owner production hosts, chown to 10001:10001 and chmod 0600 on keys.
    crt.chmod(0o644)
    key.chmod(0o644)


def main() -> int:
    parser = argparse.ArgumentParser(description="Generate local dev CA, node/client certs, and RBAC .env")
    parser.add_argument("--out-dir", type=Path, default=Path("infra/certs"))
    parser.add_argument("--env-out", type=Path, default=None)
    parser.add_argument("--nodes", type=int, default=3, choices=[3, 5])
    parser.add_argument("--days", type=int, default=90)
    args = parser.parse_args()

    if shutil.which("openssl") is None:
        print("error: openssl CLI not found on PATH", file=sys.stderr)
        return 1

    args.out_dir.mkdir(parents=True, exist_ok=True)
    ca_key = args.out_dir / "ca.key.pem"
    ca_crt = args.out_dir / "ca.crt.pem"

    run_openssl(["ecparam", "-name", "prime256v1", "-genkey", "-noout", "-out", str(ca_key)])
    run_openssl([
        "req", "-x509", "-new", "-nodes", "-key", str(ca_key),
        "-sha256", "-days", str(args.days),
        "-subj", "/CN=quorumdb-local-dev-ca",
        "-addext", "basicConstraints=critical,CA:TRUE",
        "-addext", "keyUsage=critical,keyCertSign,cRLSign",
        "-addext", "subjectKeyIdentifier=hash",
        "-out", str(ca_crt),
    ])
    ca_crt.chmod(0o644)
    ca_key.chmod(0o600)

    for nid in range(1, args.nodes + 1):
        gen_leaf(
            args.out_dir,
            f"node{nid}",
            f"quorumdb-node-{nid}",
            [f"quorumdb-node-{nid}", f"node{nid}", "localhost", "127.0.0.1"],
            ca_crt,
            ca_key,
            args.days,
        )

    gen_leaf(
        args.out_dir,
        "client",
        "quorumdb-client",
        ["quorumdb-client", "localhost", "127.0.0.1"],
        ca_crt,
        ca_key,
        args.days,
    )

    if args.env_out is not None:
        args.env_out.parent.mkdir(parents=True, exist_ok=True)
        adm_tok = f"adm-{secrets.token_hex(24)}"
        env_text = (
            "QUORUM_REQUIRE_CLIENT_MTLS=true\n"
            f"QUORUM_RO_TOKENS=ro-{secrets.token_hex(24)}\n"
            f"QUORUM_RW_TOKENS=rw-{secrets.token_hex(24)}\n"
            f"QUORUM_ADMIN_TOKENS={adm_tok}\n"
            f"QUORUM_PEER_TOKEN=peer-{secrets.token_hex(24)}\n"
            "RUST_LOG=quorum_server=info\n"
        )
        args.env_out.write_text(env_text, encoding="utf-8")
        args.env_out.chmod(0o600)
        prom_tok_file = args.out_dir / "quorum_metrics_token"
        prom_tok_file.write_text(adm_tok, encoding="utf-8")
        prom_tok_file.chmod(0o644)

    print(f"Generated dev CA + {args.nodes} node mTLS certs + client cert in {args.out_dir}")
    if args.env_out is not None:
        print(f"Generated ephemeral RBAC tokens in {args.env_out} (excluded from Git)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
