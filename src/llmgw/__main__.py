"""Entrypoint: `python -m llmgw <mode>` or `llmgw <mode>`.

Shutdown: `docker stop` sends SIGTERM. The worker and sweeper turn the first
SIGTERM or SIGINT into a cancel of their main task, so the worker drains its
pending finishes; the handler is one-shot, so a second signal can't interrupt
the drain (it gets the default action instead). The gateway leaves signals to
uvicorn, which gives streams `shutdown_grace_s` and then cancels them.
"""

import argparse
import asyncio
import contextlib
import json
import os
import signal
import sys
from collections.abc import Coroutine
from typing import Any

MODES = (
    "gateway", "mock-provider", "create-key", "seed", "set-weight", "set-webhook", "check-ledger", "worker", "sweeper", "reconciler",
)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="llmgw")
    parser.add_argument("mode", choices=MODES)
    parser.add_argument("--team-id", type=int, help="create-key, set-weight, set-webhook: the team")
    parser.add_argument("--weight", type=int, help="set-weight: the team's scheduling weight (> 0)")
    parser.add_argument("--weights", help="seed: comma-separated weight per team, e.g. 1,1,3 (default all 1)")
    parser.add_argument("--org", default="seed", help="seed: the org's name")
    parser.add_argument("--teams", type=int, default=1, help="seed: how many teams to create")
    parser.add_argument("--fund", type=int, default=100_000_000, help="seed: org funding, micro-credits")
    parser.add_argument("--grant", type=int, default=10_000_000, help="seed: grant per team, micro-credits")
    parser.add_argument("--url", help="set-webhook: where to POST the team's job events")
    parser.add_argument("--rotate-secret", action="store_true", help="set-webhook: replace the signing secret")
    parser.add_argument("--allow-http", action="store_true", help="set-webhook: accept an http:// URL")
    parser.add_argument("--remove", action="store_true", help="set-webhook: delete the team's webhook")
    parser.add_argument("--org-id", type=int, help="reconciler: the org that owns the provider key")
    parser.add_argument("--from", dest="start", help="reconciler: first hour, ISO 8601 UTC (default: 72 h before --to)")
    parser.add_argument("--to", dest="end", help="reconciler: end of the window (default: the last hour past the lag)")
    parser.add_argument("--apply", action="store_true", help="reconciler: post corrections for the drift found")
    parser.add_argument("--max-drift-pct", type=float, default=5.0,
                        help="reconciler: --apply refuses drift above this share of the books (default 5, inf: no limit)")
    parser.add_argument("--allow-missing-hours", action="store_true",
                        help="reconciler: --apply even if the export lacks an hour we have usage for")
    args = parser.parse_args(argv)

    if args.mode == "gateway":
        import uvicorn

        from llmgw import config, logs
        from llmgw.gateway.app import create_app

        settings = config.load()
        logs.configure(settings.log_format, settings.log_level)
        # uvicorn captures SIGTERM, shuts down, restores the previous handler and
        # re-raises the signal; with the default handler that ends the process
        # with -15. This one makes a clean shutdown exit 0.
        signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
        uvicorn.run(
            create_app(settings), host=settings.host, port=settings.port,
            # Keep our log handler instead of uvicorn's dictConfig.
            log_config=None,
            timeout_graceful_shutdown=settings.shutdown_grace_s,
        )
        return 0

    if args.mode == "mock-provider":
        import uvicorn

        from llmgw import logs
        from llmgw.mock_provider import create_app

        logs.configure(os.environ.get("LLMGW_LOG_FORMAT", "console"), os.environ.get("LLMGW_LOG_LEVEL", "info"))
        from llmgw import mock_scenario

        tpm, rpm = os.environ.get("LLMGW_MOCK_TPM"), os.environ.get("LLMGW_MOCK_RPM")
        path = os.environ.get("LLMGW_MOCK_SCENARIO")
        scenario = mock_scenario.load(path) if path else None
        uvicorn.run(
            create_app(tpm=int(tpm) if tpm else None, rpm=int(rpm) if rpm else None, scenario=scenario),
            host=os.environ.get("LLMGW_MOCK_HOST", "127.0.0.1"),
            port=int(os.environ.get("LLMGW_MOCK_PORT", "8100")),
            log_config=None,
        )
        return 0

    if args.mode == "create-key":
        if args.team_id is None:
            parser.error("create-key needs --team-id")
        print(asyncio.run(_create_key(args.team_id)))
        return 0

    if args.mode == "seed":
        if args.teams < 1 or args.grant <= 0 or args.fund <= 0:
            parser.error("seed needs --teams >= 1 and positive --fund and --grant")
        if args.fund < args.teams * args.grant:
            parser.error(f"--fund {args.fund} can't cover {args.teams} grants of {args.grant}")
        weights = [1] * args.teams
        if args.weights:
            try:
                weights = [int(w) for w in args.weights.split(",")]
            except ValueError:
                parser.error("--weights must be comma-separated integers")
            if len(weights) != args.teams or min(weights) < 1:
                parser.error(f"--weights needs {args.teams} positive integers, one per team")
        print(json.dumps(asyncio.run(_seed(args.org, args.teams, args.fund, args.grant, weights))))
        return 0

    if args.mode == "set-weight":
        if args.team_id is None or args.weight is None or args.weight < 1:
            parser.error("set-weight needs --team-id and --weight >= 1")
        if not asyncio.run(_set_weight(args.team_id, args.weight)):
            print(f"llmgw: no team {args.team_id}", file=sys.stderr)
            return 1
        return 0

    if args.mode == "set-webhook":
        from llmgw import webhooks

        if args.team_id is None or bool(args.url) == args.remove:
            parser.error("set-webhook needs --team-id and either --url or --remove")
        if args.url:
            try:
                webhooks.check_url(args.url, allow_http=args.allow_http)
            except ValueError as e:
                parser.error(str(e))
        return asyncio.run(_set_webhook(args.team_id, args.url, args.rotate_secret))

    if args.mode == "check-ledger":
        problems = asyncio.run(_check_ledger())
        for p in problems:
            print(p)
        print(f"{len(problems)} problem(s)", file=sys.stderr)
        return 1 if problems else 0

    if args.mode == "sweeper":
        with contextlib.suppress(KeyboardInterrupt):
            asyncio.run(_until_signal(_sweep()))
        return 0

    if args.mode == "worker":
        from llmgw import config, logs
        from llmgw.jobs import worker

        settings = config.load()
        logs.configure(settings.log_format, settings.log_level)
        with contextlib.suppress(KeyboardInterrupt):
            asyncio.run(_until_signal(worker.serve(settings)))
        return 0

    from llmgw import config, logs, reconcile

    settings = config.load()
    logs.configure(settings.log_format, settings.log_level)
    if args.org_id is None:
        parser.error("reconciler needs --org-id")
    try:
        start, end = reconcile.window(args.start, args.end, lag_s=settings.reconcile_lag_s)
        report = asyncio.run(reconcile.run(
            settings, org_id=args.org_id, start=start, end=end, apply=args.apply,
            max_drift_pct=args.max_drift_pct, allow_missing_hours=args.allow_missing_hours,
        ))
    except Exception as e:
        print(f"llmgw: reconciler: {e or type(e).__name__}", file=sys.stderr)
        return 2
    print(report.render())
    return report.exit_code


async def _until_signal(coro: Coroutine[Any, Any, None]) -> None:
    """Run `coro` until it returns or the first SIGTERM/SIGINT cancels it."""
    loop = asyncio.get_running_loop()
    main = asyncio.ensure_future(coro)
    sigs = (signal.SIGTERM, signal.SIGINT)

    def stop() -> None:
        for sig in sigs:  # one-shot: a second signal mustn't cancel the drain
            loop.remove_signal_handler(sig)
        main.cancel()

    for sig in sigs:
        loop.add_signal_handler(sig, stop)
    # wait, not await: a cancel of this task is not swallowed, and only a
    # cancelled `main` (our signal) counts as a clean exit.
    await asyncio.wait([main])
    if not main.cancelled():
        main.result()


async def _seed(org_name: str, teams: int, fund: int, grant: int, weights: list[int]) -> dict[str, Any]:
    """One transaction: an org funded with `fund`, `teams` teams granted `grant` each, a key each."""
    import asyncpg

    from llmgw import auth, config
    from llmgw.ledger import accounts, postings

    conn = await asyncpg.connect(config.load().database_url)
    try:
        async with conn.transaction():
            org = await accounts.create_org(conn, org_name)
            await postings.fund_org(conn, org_id=org.org_id, amount=fund, idempotency_key=f"seed:{org.org_id}:fund")
            out = []
            for i in range(1, teams + 1):
                team = await accounts.create_team(conn, org.org_id, f"team-{i}", weight=weights[i - 1])
                await postings.grant(
                    conn, team_id=team.team_id, amount=grant, idempotency_key=f"seed:{team.team_id}:grant"
                )
                key = await auth.create_api_key(conn, team.team_id)
                out.append({"team_id": team.team_id, "name": f"team-{i}", "key": key, "weight": weights[i - 1]})
        return {"org_id": org.org_id, "teams": out}
    finally:
        await conn.close()


async def _set_weight(team_id: int, weight: int) -> bool:
    import asyncpg

    from llmgw import config

    conn = await asyncpg.connect(config.load().database_url)
    try:
        return await conn.fetchval("UPDATE teams SET weight = $2 WHERE id = $1 RETURNING true", team_id, weight) is True
    finally:
        await conn.close()


async def _set_webhook(team_id: int, url: str | None, rotate: bool) -> int:
    """Set the team's webhook (url None: remove it). Prints the secret when it is new."""
    import asyncpg

    from llmgw import config, webhooks

    conn = await asyncpg.connect(config.load().database_url)
    try:
        if url is None:
            if not await webhooks.remove_webhook(conn, team_id):
                print(f"llmgw: team {team_id} has no webhook", file=sys.stderr)
                return 1
            return 0
        try:
            secret = await webhooks.set_webhook(conn, team_id=team_id, url=url, rotate=rotate)
        except asyncpg.ForeignKeyViolationError:
            print(f"llmgw: no team {team_id}", file=sys.stderr)
            return 1
        if secret is not None:
            print(secret)
        return 0
    finally:
        await conn.close()


async def _check_ledger() -> list[str]:
    import asyncpg

    from llmgw import config
    from llmgw.ledger.checks import check_ledger

    conn = await asyncpg.connect(config.load().database_url)
    try:
        async with conn.transaction(isolation="repeatable_read", readonly=True):
            return await check_ledger(conn)
    finally:
        await conn.close()


async def _create_key(team_id: int) -> str:
    import asyncpg

    from llmgw import auth, config

    conn = await asyncpg.connect(config.load().database_url)
    try:
        async with conn.transaction():
            return await auth.create_api_key(conn, team_id)
    finally:
        await conn.close()


async def _sweep() -> None:
    from llmgw import config, logs, looplag, metrics, sweeper, webhooks
    from llmgw.db import create_pool

    settings = config.load()
    logs.configure(settings.log_format, settings.log_level)
    if settings.metrics_port is not None:
        metrics.serve(settings.metrics_port, settings.metrics_host)
    pool = await create_pool(settings)
    lag = asyncio.create_task(looplag.monitor(settings.loop_lag_interval_s))
    http = webhooks.http_client(settings)
    # Two tasks, so a slow receiver never delays hold expiry or lease reclaim.
    tasks = [
        asyncio.create_task(sweeper.run(
            pool, interval_s=settings.sweep_interval_s, batch=settings.sweep_batch,
            retry_base_s=settings.job_retry_base_s, retry_cap_s=settings.job_retry_cap_s,
            ledger_check_interval_s=settings.ledger_check_interval_s,
        )),
        asyncio.create_task(webhooks.Deliverer(settings, pool=pool, http=http).run()),
    ]
    try:
        await asyncio.gather(*tasks)
    finally:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await http.aclose()
        await looplag.stop(lag)
        await pool.close()


if __name__ == "__main__":
    sys.exit(main())
