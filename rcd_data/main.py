"""RCD Corp synthetic data generator — CLI orchestrator."""
from __future__ import annotations

import os
import random
import sys
import time
from datetime import datetime, timedelta
from pathlib import Path
from typing import Annotated, Optional

import numpy as np
import pandas as pd
import structlog
import typer
from faker import Faker
from tqdm import tqdm

from .generators import (
    FinanceGenerator,
    HRGenerator,
    ManufacturingGenerator,
    MarketingGenerator,
    MasterDataGenerator,
    ObservabilityGenerator,
    SalesGenerator,
    SocialMediaGenerator,
    SupplyChainGenerator,
    SupportGenerator,
)
from .generators.base import SINK_FLAG_HELP, MasterCache, SinkDispatcher, load_profile
from .routing import RELATIONAL_TABLES, Destination, destination_for
from .utils.time_utils import generate_crisis_days

log = structlog.get_logger()

app = typer.Typer(
    name="rcd-data",
    help="RCD Corp synthetic data generator.",
    add_completion=False,
)

DEFAULT_CONFIG = str(Path(__file__).parent / "config.yaml")

DOMAIN_MAP: dict[str, type] = {
    "master_data": MasterDataGenerator,
    "sales": SalesGenerator,
    "finance": FinanceGenerator,
    "marketing": MarketingGenerator,
    "social_media": SocialMediaGenerator,
    "supply_chain": SupplyChainGenerator,
    "manufacturing": ManufacturingGenerator,
    "hr": HRGenerator,
    "support": SupportGenerator,
    "observability": ObservabilityGenerator,
}

FACT_DOMAINS = [
    "sales",
    "finance",
    "marketing",
    "social_media",
    "supply_chain",
    "manufacturing",
    "hr",
    "support",
    "observability",
]


#: SQL Server's dataset is generated from ``seed + SECOND_DATASET_SEED_OFFSET``.
#: Large enough that stream ticks (``seed + tick``) never overlap the two.
SECOND_DATASET_SEED_OFFSET = 1_000_000

#: Domains that produce relational tables, i.e. the ones SQL Server's dataset needs.
RELATIONAL_DOMAINS = [d for d in FACT_DOMAINS if d not in ("social_media", "observability")]


def _seed_all(seed: int) -> None:
    random.seed(seed)
    np.random.seed(seed)
    Faker.seed(seed)


_CACHE_TABLES = [
    "customers", "products", "employees", "suppliers",
    "stores", "warehouses", "fx_rates",
    "campaigns", "orders",
]
_REQUIRED_CACHE_TABLES = {
    "customers", "products", "employees", "suppliers", "stores", "warehouses",
}


def _read_from_files(table_name: str, full_config: dict) -> pd.DataFrame | None:
    """Read a table from whichever file sink wrote it, or None if absent."""
    out = full_config.get("output", {})
    candidates = [
        Path(out.get("parquet_path", "./output/parquet")) / table_name / "data.parquet",
        Path(out.get("csv_path", "./output/csv")) / f"{table_name}.csv",
        Path(out.get("xlsx_path", "./output/xlsx")) / f"{table_name}.xlsx",
    ]
    for path in candidates:
        if not path.exists():
            continue
        if path.suffix == ".parquet":
            return pd.read_parquet(path)
        if path.suffix == ".csv":
            return pd.read_csv(path)
        return pd.read_excel(path)
    return None


def _read_routed_table(
    table_name: str, full_config: dict, store: Destination | None = None
) -> pd.DataFrame | None:
    """Read a table from its routed destination, or None if unavailable.

    Under ``--sink native`` the master tables live in Postgres rather than on
    disk, so `stream` can't rebuild its FK cache from files alone.
    """
    dest = destination_for(table_name)
    if store is not None and table_name in RELATIONAL_TABLES:
        dest = store
    out = full_config.get("output", {})

    if dest in (Destination.POSTGRES, Destination.SQLSERVER):
        from sqlalchemy import create_engine, inspect

        if dest is Destination.POSTGRES:
            url = out.get("postgres_url") or os.environ.get("RCD_POSTGRES_URL")
        else:
            url = out.get("sqlserver_url") or os.environ.get("RCD_SQLSERVER_URL")
        if not url:
            return None
        engine = create_engine(url, pool_pre_ping=True)
        if not inspect(engine).has_table(table_name):
            return None
        return pd.read_sql_table(table_name, engine)

    if dest is Destination.MONGODB:
        from pymongo import MongoClient

        url = out.get("mongodb_url") or os.environ.get("RCD_MONGODB_URL")
        if not url:
            return None
        collection = MongoClient(url).get_default_database()[table_name]
        if collection.estimated_document_count() == 0:
            return None
        return pd.DataFrame(list(collection.find({}, {"_id": 0})))

    if dest in (Destination.CSV, Destination.PARQUET, Destination.XLSX):
        return _read_from_files(table_name, full_config)

    # OTel-routed tables are write-only; nothing in _CACHE_TABLES routes there.
    return None


def _load_master_cache(
    full_config: dict, sink: str = "native", store: Destination | None = None
) -> MasterCache:
    """Rebuild the FK cache from previously generated output.

    In ``native`` mode each table is read from its routed home, or from
    ``store`` for the relational tables when SQL Server's dataset is wanted.
    For the single-target export sinks everything is read back off disk.
    """
    routed = sink == "native"

    tables: dict[str, pd.DataFrame] = {}
    for table_name in _CACHE_TABLES:
        df = (
            _read_routed_table(table_name, full_config, store)
            if routed
            else _read_from_files(table_name, full_config)
        )
        if df is not None and not df.empty:
            tables[table_name] = df

    missing = _REQUIRED_CACHE_TABLES - set(tables.keys())
    if missing:
        if routed:
            where = ", ".join(
                f"{t}→{store or destination_for(t)}" for t in sorted(missing)
            )
            typer.echo(
                f"Missing master tables: {sorted(missing)} (expected at {where}).\n"
                "Run 'rcd-data generate --sink native' first, and make sure the "
                "matching RCD_*_URL env vars are set.",
                err=True,
            )
        else:
            typer.echo(
                f"Missing master tables: {sorted(missing)}. "
                f"Run 'rcd-data generate --sink {sink}' first.",
                err=True,
            )
        raise typer.Exit(1)

    cache = MasterCache()
    cache.populate(tables)
    return cache


def _resolve_domains(only: str | None) -> list[str]:
    if only is None:
        return FACT_DOMAINS
    requested = [d.strip() for d in only.split(",")]
    unknown = [d for d in requested if d not in DOMAIN_MAP and d != "master_data"]
    if unknown:
        typer.echo(f"Unknown domains: {unknown}. Valid: {list(DOMAIN_MAP.keys())}", err=True)
        raise typer.Exit(1)
    return requested


@app.command()
def generate(
    profile: Annotated[str, typer.Option("--profile", "-p", help="Profile: demo | standard | loadtest")] = "demo",
    seed: Annotated[int, typer.Option("--seed", "-s", help="Random seed for reproducibility")] = 42,
    sink: Annotated[str, typer.Option("--sink", help=f"Output sink: {SINK_FLAG_HELP}")] = "native",
    only: Annotated[Optional[str], typer.Option("--only", help="Comma-separated list of domains to generate")] = None,
    config: Annotated[str, typer.Option("--config", "-c", help="Path to config.yaml")] = DEFAULT_CONFIG,
) -> None:
    """Generate synthetic RCD Corp data and write to the selected sink(s)."""
    t_start = time.perf_counter()
    log.info("generation_start", profile=profile, seed=seed, sink=sink)

    profile_cfg, full_config = load_profile(config, profile)
    dispatcher = SinkDispatcher.from_flag(sink, profile_cfg, full_config)

    # Make the mode explicit: "native" and "all" differ enormously in what
    # they write, and the distinction is easy to miss in a scrollback.
    if dispatcher.is_routed:
        from .routing import validate_routes

        validate_routes()
        typer.echo(
            "Routing each table to its own store (run 'rcd-data info' for the map)."
        )
    else:
        typer.echo(f"Export mode: writing every table to '{sink}'.")

    _generate_dataset(dispatcher, profile_cfg, full_config, seed, only)

    if dispatcher.is_routed:
        second_seed = seed + SECOND_DATASET_SEED_OFFSET
        typer.echo(f"Generating SQL Server's own dataset (seed={second_seed})")
        _generate_dataset(
            SinkDispatcher.for_second_dataset(profile_cfg, full_config),
            profile_cfg,
            full_config,
            second_seed,
            only,
            store=Destination.SQLSERVER,
        )

    elapsed = round(time.perf_counter() - t_start, 2)
    typer.echo(f"Done. Total elapsed: {elapsed}s")
    log.info("generation_complete", profile=profile, elapsed_s=elapsed)


def _generate_dataset(
    dispatcher: SinkDispatcher,
    profile_cfg,
    full_config: dict,
    seed: int,
    only: str | None,
    store: Destination | None = None,
) -> None:
    """Generate one company history and write it through ``dispatcher``.

    ``store`` marks SQL Server's dataset, which only needs the domains that
    produce relational tables.
    """
    # Seed all RNG sources
    _seed_all(seed)
    domains = _resolve_domains(only)
    if store is not None:
        domains = [d for d in domains if d in RELATIONAL_DOMAINS or d == "master_data"]
        if not domains:
            return

    # Master data. A partial run must reference the masters already stored,
    # not fresh ones, or its rows would violate the foreign keys.
    cache = None
    if only is not None and dispatcher.is_routed and "master_data" not in domains:
        cache = _stored_master_cache(full_config, store)
    if cache is None:
        cache = MasterCache()
        typer.echo(f"[1/3] Generating master data (profile={profile_cfg.name}, seed={seed})")
        master_gen = MasterDataGenerator(seed=seed)
        master_tables = master_gen.generate(cache, profile_cfg, crisis_days=[])
        cache.populate(master_tables)
        if only is None:
            dispatcher.write_all(master_tables)
        log.info(
            "master_data_complete",
            tables=list(master_tables.keys()),
            rows={k: len(v) for k, v in master_tables.items()},
        )

    # Pick crisis days
    crisis_days = generate_crisis_days(
        profile_cfg.start,
        profile_cfg.end,
        profile_cfg.crisis_freq_per_month,
        np.random.default_rng(seed + 1),
    )
    log.info("crisis_days", days=[str(d) for d in crisis_days])

    # Fact domains
    typer.echo(f"[2/3] Generating {len(domains)} fact domain(s): {', '.join(domains)}")

    for domain_name in tqdm(domains, desc="Domains", unit="domain"):
        gen_cls = DOMAIN_MAP[domain_name]
        gen = gen_cls(seed=seed)
        t_domain = time.perf_counter()

        # The chunked path only adds telemetry, which SQL Server doesn't take.
        if profile_cfg.name == "loadtest" and store is None and hasattr(gen, "generate_chunked"):
            chunk_count = 0
            for chunk in gen.generate_chunked(cache, profile_cfg, crisis_days, profile_cfg.chunk_size):
                dispatcher.write_all(chunk, force_parquet_for_high_vol=True)
                # Populate order cache from sales chunks
                if "orders" in chunk:
                    cache.populate({"orders": chunk["orders"]})
                chunk_count += 1
            log.info("domain_complete_chunked", domain=domain_name, chunks=chunk_count, elapsed=round(time.perf_counter() - t_domain, 2))
        else:
            tables = gen.generate(cache, profile_cfg, crisis_days)
            # Populate FK caches from fact tables
            if "orders" in tables:
                cache.populate({"orders": tables["orders"]})
            if "campaigns" in tables:
                cache.populate({"campaigns": tables["campaigns"]})
            dispatcher.write_all(tables)
            log.info(
                "domain_complete",
                domain=domain_name,
                tables=list(tables.keys()),
                rows={k: len(v) for k, v in tables.items()},
                elapsed=round(time.perf_counter() - t_domain, 2),
            )

    typer.echo("[3/3] Adding foreign keys")
    dispatcher.finalize(strict=only is None)


def _stored_master_cache(full_config: dict, store: Destination | None) -> MasterCache | None:
    """The FK cache read back from the stores, or None if nothing is there yet."""
    try:
        return _load_master_cache(full_config, "native", store)
    except typer.Exit:
        log.warning("master_data_not_stored", hint="generating masters that are not written")
        return None


@app.command()
def validate(
    output: Annotated[str, typer.Option("--output", "-o", help="Path to generated file output")] = "./output",
    format: Annotated[
        str,
        typer.Option(
            "--format",
            "-f",
            help=(
                "Where to read tables from: native (each table from its routed "
                "store) | parquet | csv | jsonl | xlsx | postgres | sqlserver | mongodb"
            ),
        ),
    ] = "native",
) -> None:
    """Run referential integrity checks on generated data.

    With the default ``native`` format each table is read from the store it was
    routed to, so this is a cross-store check: it verifies that, for example,
    ``ticket_messages`` in MongoDB still reference ``tickets`` in Postgres.
    """
    if format == "native":
        typer.echo("Running cross-store referential integrity checks (native routing)...")
    else:
        typer.echo(f"Running referential integrity checks on {output} ({format})...")
    # Native reads each table from its primary home; a second pass checks SQL
    # Server's own dataset (non-relational tables are skipped there).
    for source in ["native", "sqlserver"] if format == "native" else [format]:
        _run_integrity_checks(output, source)
    typer.echo("All checks passed.")


def _run_integrity_checks(output: str, format: str) -> None:
    import subprocess

    env = {**os.environ, "RCD_OUTPUT_DIR": output, "RCD_OUTPUT_FORMAT": format}
    result = subprocess.run(
        [
            sys.executable, "-m", "pytest",
            "rcd_data/tests/test_referential_integrity.py",
            "-v",
            "--tb=short",
            # Surfaced below so "everything skipped" can't masquerade as a pass.
            "-rs",
        ],
        check=False,
        capture_output=True,
        text=True,
        env=env,
    )
    typer.echo(result.stdout, nl=False)
    if result.stderr:
        typer.echo(result.stderr, nl=False, err=True)

    if result.returncode != 0:
        typer.echo("Some checks failed. See output above.", err=True)
        raise typer.Exit(result.returncode)

    # pytest exits 0 when every test skips, which would otherwise read as a
    # clean bill of health for data that was never actually looked at.
    if " passed" not in result.stdout:
        typer.echo(
            "No checks ran — every table was skipped, meaning none could be read.\n"
            f"Check that 'rcd-data generate --sink {format}' has run and that the "
            "matching RCD_*_URL env vars are set.",
            err=True,
        )
        raise typer.Exit(1)


@app.command()
def info(
    config: Annotated[str, typer.Option("--config", "-c")] = DEFAULT_CONFIG,
) -> None:
    """Show profile sizes and output schema summary."""
    from .generators.base import load_config
    cfg = load_config(config)
    typer.echo("RCD Corp Data Generator\n")
    typer.echo("Profiles:")
    for name, p in cfg.get("profiles", {}).items():
        typer.echo(
            f"  {name:12s}  customers={p['n_customers']:>8,}  orders={p['n_orders']:>12,}  days={p['date_range_days']}"
        )
    typer.echo(f"\nDomains: {', '.join(DOMAIN_MAP.keys())}")
    typer.echo(f"Sinks:   {SINK_FLAG_HELP}")

    from .routing import describe_routes, validate_routes

    typer.echo("\nNative routing (--sink native) — each table written once:")
    typer.echo(describe_routes())
    try:
        validate_routes()
    except ValueError as exc:
        typer.echo(f"\nWARNING: {exc}", err=True)


@app.command()
def stream(
    profile: Annotated[str, typer.Option("--profile", "-p", help="Profile name for FK pool sizing")] = "demo",
    seed: Annotated[int, typer.Option("--seed", "-s", help="Base random seed")] = 42,
    sink: Annotated[str, typer.Option("--sink", help=f"Output sink: {SINK_FLAG_HELP}")] = "native",
    rows_per_tick: Annotated[int, typer.Option("--rows-per-tick", "-r", help="Rows per domain per tick")] = 25,
    interval: Annotated[int, typer.Option("--interval", "-i", help="Seconds between ticks; 0=fire once and exit")] = 300,
    config: Annotated[str, typer.Option("--config", "-c", help="Path to config.yaml")] = DEFAULT_CONFIG,
) -> None:
    """Stream synthetic rows to existing output every --interval seconds."""
    _seed_all(seed)
    profile_cfg, full_config = load_profile(config, profile)
    dispatcher = SinkDispatcher.from_flag(sink, profile_cfg, full_config)

    typer.echo("Loading master cache from existing output...")
    # One entry per dataset: (dispatcher, FK cache, base seed, domains).
    datasets = [(dispatcher, _load_master_cache(full_config, sink), seed, FACT_DOMAINS)]
    if dispatcher.is_routed:
        datasets.append((
            SinkDispatcher.for_second_dataset(profile_cfg, full_config),
            _load_master_cache(full_config, sink, Destination.SQLSERVER),
            seed + SECOND_DATASET_SEED_OFFSET,
            RELATIONAL_DOMAINS,
        ))
    typer.echo(
        f"Streaming {rows_per_tick} rows/domain every {interval}s across "
        f"{len(FACT_DOMAINS)} domains. Ctrl+C to stop."
    )

    tick = 0
    try:
        while True:
            t0 = time.perf_counter()
            now_end = datetime.now()
            now_start = now_end - timedelta(seconds=max(interval, 60))

            for target, cache, base_seed, domains in datasets:
                target.append_all(_generate_tick(
                    cache, domains, base_seed + tick, rows_per_tick, now_start, now_end
                ))

            elapsed = round(time.perf_counter() - t0, 2)
            log.info("tick_complete", tick=tick, rows_per_domain=rows_per_tick, elapsed_s=elapsed)
            typer.echo(f"  tick={tick}  elapsed={elapsed}s")
            tick += 1

            if interval == 0:
                break
            remaining = interval - (time.perf_counter() - t0)
            if remaining > 0:
                time.sleep(remaining)

    except KeyboardInterrupt:
        typer.echo(f"\nStopped after {tick} tick(s).")


def _generate_tick(
    cache: MasterCache,
    domains: list[str],
    seed: int,
    rows_per_tick: int,
    start: datetime,
    end: datetime,
) -> dict[str, pd.DataFrame]:
    """One streaming batch per domain, extending the cache with new order/campaign ids."""
    tick_rng = np.random.default_rng(seed)
    all_tables: dict[str, pd.DataFrame] = {}
    for domain_name in domains:
        gen = DOMAIN_MAP[domain_name](seed=seed)
        # Snapshot FK arrays that generators may overwrite during generate()
        saved_order_ids = cache.order_ids.copy()
        saved_campaign_ids = cache.campaign_ids.copy()
        tables = gen.generate_batch(cache, rows_per_tick, start, end, tick_rng)
        # Restore snapshot + extend with any new IDs generated this tick
        if "orders" in tables and not tables["orders"].empty:
            new_ids = tables["orders"]["id"].to_numpy().astype("U36")
            cache.order_ids = np.concatenate([saved_order_ids, new_ids])
        else:
            cache.order_ids = saved_order_ids
        if "campaigns" in tables and not tables["campaigns"].empty:
            new_cids = tables["campaigns"]["id"].to_numpy().astype("U36")
            cache.campaign_ids = np.concatenate([saved_campaign_ids, new_cids])
        else:
            cache.campaign_ids = saved_campaign_ids
        all_tables.update(tables)
    return all_tables


@app.command()
def serve(
    host: Annotated[str, typer.Option("--host", envvar="RCD_API_HOST", help="Bind host")] = "127.0.0.1",
    port: Annotated[int, typer.Option("--port", "-p", envvar="RCD_API_PORT", help="Bind port")] = 8000,
    reload: Annotated[bool, typer.Option("--reload", help="Auto-reload on code changes (dev only)")] = False,
) -> None:
    """Serve the REST + GraphQL query API over the postgres sink (RCD_POSTGRES_URL)."""
    import uvicorn

    typer.echo(f"Serving REST at http://{host}:{port}/api/v1 and GraphQL at http://{host}:{port}/graphql")
    uvicorn.run("rcd_data.api.app:app", host=host, port=port, reload=reload)


if __name__ == "__main__":
    app()
