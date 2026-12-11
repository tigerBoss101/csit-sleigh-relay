import argparse
import asyncio
import os
from relay import Relay


if os.path.isfile(".env"):
    from dotenv import load_dotenv
    load_dotenv()


relay: Relay | None = None


async def main() -> None:
    global relay

    ap = argparse.ArgumentParser()
    ap.add_argument("--stage", type=int, default=1)
    ap.add_argument("--notes", action="store_true", help="print the notes for every shift you have unlocked")
    args = ap.parse_args()

    url = "https://mini-ctf-relay.csit-events.sg"
    launch_key = os.getenv("LAUNCH_KEY")

    relay = Relay(url, launch_key, stage=args.stage)
    if args.notes:
        notes = await relay.get_notes()
        print(notes)
        return

    await relay.login()
    await relay.start_run()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        asyncio.run(relay.abandon())
