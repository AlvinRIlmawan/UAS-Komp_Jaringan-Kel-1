"""Client interaktif sederhana untuk demonstrasi pipeline ETL."""
from __future__ import annotations

import subprocess
import sys

MENU = """
=== DISASTER DATA AGGREGATOR | CLIENT ===
1. Demo offline (fixture sintetis)
2. Ekstraksi data nyata dari BMKG + USGS + GDELT
3. Lihat statistik database
4. Benchmark sinkron vs Celery/RabbitMQ
5. Keluar
"""


def run_command(*args: str) -> None:
    command = [sys.executable, "cli.py", *args]
    subprocess.run(command, check=False)


def main() -> None:
    while True:
        print(MENU)
        choice = input("Pilih menu [1-5]: ").strip()
        if choice == "1":
            run_command("demo", "--wait")
        elif choice == "2":
            run_command("run-once", "--providers", "bmkg", "usgs", "gdelt", "--wait")
        elif choice == "3":
            run_command("stats")
        elif choice == "4":
            run_command("benchmark", "--records", "2000", "--batch-size", "200")
        elif choice == "5":
            print("Client ditutup.")
            break
        else:
            print("Pilihan tidak valid. Silakan pilih 1 sampai 5.")


if __name__ == "__main__":
    main()
