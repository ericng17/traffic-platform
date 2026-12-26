import argparse
import json
import time
from dataclasses import replace

from .settings import Settings
from .store import Store


def main():
    parser = argparse.ArgumentParser(description="Traffic data and forecasting infrastructure")
    sub = parser.add_subparsers(dest="command", required=True)
    from .lake_cli import arguments as lake_arguments
    lake_arguments(sub)
    sub.add_parser("init")
    sub.add_parser("status")
    sub.add_parser("api")
    from .crawler_runtime import arguments as crawler_arguments
    crawler_arguments(sub.add_parser('crawl', help='Standalone Bucket crawler; no database credentials'))
    from .crawler_ui import arguments as crawler_ui_arguments
    crawler_ui_arguments(sub.add_parser('crawl-ui', help='Read-only crawler image monitor'))
    from .backup_cli import arguments as backup_arguments
    backup_arguments(sub.add_parser('backup', help='Encrypted operational backup and restore'))
    p = sub.add_parser("collect")
    p.add_argument("--config", default="config/collector-28.json")
    p.add_argument("--once", action="store_true")
    p = sub.add_parser("collector-status")
    p.add_argument("--config", default="config/collector-28.json")
    p.add_argument("--start", required=True, help="UTC timestamp, inclusive scheduled slot")
    p.add_argument("--end", required=True, help="UTC timestamp, exclusive scheduled slot")
    p = sub.add_parser("collector-probe")
    p.add_argument("--config", default="config/collector-28.json")
    p.add_argument("--output")
    p = sub.add_parser("restore-artifacts")
    p.add_argument("--manifest", default="config/artifacts-28.json")
    p.add_argument("--cache-dir", default="artifacts/_recovery_cache")
    p.add_argument("--plan", action="store_true")
    p.add_argument("--output")
    p = sub.add_parser("dispatch")
    p.add_argument("--once", action="store_true")
    p = sub.add_parser("publish")
    p.add_argument("--manifest", required=True)
    p.add_argument("--sha256")
    p.add_argument("--replay-id")
    p.add_argument("--cache", default="data/cache")
    p = sub.add_parser("watch")
    p.add_argument("--index", required=True)
    p.add_argument("--once", action="store_true")
    p.add_argument("--cache", default="data/cache")
    p = sub.add_parser("worker")
    p.add_argument("--detector-config")
    p.add_argument("--fixture", action="store_true")
    p.add_argument("--batch-size", type=int, default=16)
    p.add_argument('--cohort')
    p.add_argument('--cache-max-bytes', type=int, default=512 * 1024**2)
    p.add_argument('--download-workers', type=int, default=4)
    p.add_argument('--start-at', help='UTC Kafka record timestamp for partitions without committed offsets only')
    p.add_argument('--captured-after', help='Skip images captured before this fixed UTC boundary, including late metadata')
    p.add_argument('--group-suffix')
    p.add_argument('--max-batches', type=int)
    p.add_argument('--detector-report-output', help='Write GPU runtime identity from this worker process')
    p.add_argument('--expected-detector-id', help='Refuse a runtime that differs from the shared worker pool')
    p.add_argument('--worker-id', help='Distinct Kafka client ID; all pool members keep the same consumer group')
    p.add_argument("--cache", default="data/cache")
    p.add_argument("--once", action="store_true")
    p = sub.add_parser("detector-info")
    p.add_argument("--config", required=True)
    p.add_argument('--cohort')
    p.add_argument('--output')
    p = sub.add_parser('detector-policy-check', help='Verify pinned weights/ROI/cohort without loading CUDA')
    p.add_argument('--config', default='config/detector-28.json')
    p.add_argument('--cohort', default='config/cameras/cohort-28.json')
    p = sub.add_parser('live-counts-check', help='Read-only image/count/Silver/Gold reconciliation')
    p.add_argument('--detector-id', required=True)
    p.add_argument('--start', required=True)
    p.add_argument('--stop', required=True)
    p.add_argument('--cohort', default='config/cameras/cohort-28.json')
    p.add_argument('--detector-report')
    p.add_argument('--readback', action='store_true')
    p.add_argument('--output', required=True)
    p = sub.add_parser("stream")
    p.add_argument("--available-now", action="store_true")
    p = sub.add_parser("forecast")
    p.add_argument("--bundle", required=True)
    p.add_argument('--additional-bundle', action='append', default=[], help='Run another model in this bounded CPU process')
    p.add_argument("--device", choices=["cpu", "cuda"], default="cpu")
    p.add_argument("--allow-fixture", action="store_true")
    p.add_argument("--once", action="store_true")
    p = sub.add_parser("export-bundle")
    p.add_argument("--dataset", required=True)
    p.add_argument("--checkpoint", required=True)
    p.add_argument("--kind", choices=["stgcn", "dcrnn", "graphwavenet", "dstfgcn", "mtgnn"], required=True)
    p.add_argument("--detector-id", required=True)
    p.add_argument("--output", required=True)
    p.add_argument("--bootstrap-at")
    p = sub.add_parser("replay-counts")
    p.add_argument("--parquet", required=True)
    p.add_argument("--replay-id", required=True)
    p = sub.add_parser("import-counts")
    p.add_argument("--parquet", required=True)
    p.add_argument("--detector-id", required=True)
    p = sub.add_parser("archive")
    p.add_argument("--once", action="store_true")
    p = sub.add_parser("sync-lake")
    p.add_argument("--bucket", required=True)
    p.add_argument("--dry-run", action="store_true")
    p = sub.add_parser("fixture")
    p.add_argument("--output", default="data/demo")
    p.add_argument("--nodes", type=int, default=144)
    p.add_argument("--kind", choices=["stgcn", "dcrnn", "graphwavenet", "dstfgcn", "mtgnn"], default="stgcn")
    args = parser.parse_args()
    if args.command == 'detector-policy-check':
        from .worker import detector_policy
        config, _, _, nodes = detector_policy(args.config, args.cohort)
        print(json.dumps({'policy_verified': True, 'gpu_verified': False, 'camera_count': len(nodes),
                          'weights_sha256': config['weights_sha256'], 'roi_sha256': config['roi_sha256']}))
        return
    if args.command == 'crawl-ui':
        from .crawler_ui import command
        command(args)
        return
    if args.command == 'backup':
        from .backup_cli import command
        command(args)
        return
    if args.command == 'crawl':
        from .crawler_runtime import command
        command(args)
        return
    if args.command == "restore-artifacts":
        from .artifact_recovery import restore_command
        restore_command(args)
        return
    if args.command == "collector-probe":
        from pathlib import Path
        from .collector import load_config, probe
        config, nodes = load_config(args.config)
        result = probe(config, nodes)
        if args.output:
            output = Path(args.output)
            output.parent.mkdir(parents=True, exist_ok=True)
            output.write_text(json.dumps(result, indent=2) + '\n')
        print(json.dumps(result))
        return
    settings = Settings.env()
    store = Store(settings.database_url)
    if args.command == 'live-counts-check':
        from pathlib import Path
        from .backup_bundle import save_json
        from .live_counts import check, cohort_nodes
        report = json.loads(Path(args.detector_report).read_text()) if args.detector_report else None
        result = check(store, settings, args.detector_id, args.start, args.stop, cohort_nodes(args.cohort),
                       detector_report=report, verify_remote=args.readback)
        Path(args.output).parent.mkdir(parents=True, exist_ok=True)
        save_json(args.output, result)
        print(json.dumps(result))
        if not result['passed']:
            raise SystemExit(2)
        return
    if args.command.startswith('lake-'):
        from .lake_cli import dispatch
        if args.command != 'lake-query':
            store.ensure_schema()
        dispatch(args, store, settings)
        return
    if args.command == "init":
        from .bus import init_topics
        store.migrate()
        for lane in ("live", "backfill"):
            init_topics(replace(settings, lane=lane))
        print("Database and live/backfill topics ready")
    elif args.command == "status":
        print(json.dumps(store.status(settings.lane)))
    elif args.command == "api":
        import uvicorn
        from .api import create_app
        uvicorn.run(create_app(settings, store), host="0.0.0.0", port=8000)
    elif args.command == "dispatch":
        from .bus import dispatch
        dispatch(store, settings, args.once)
    elif args.command in ("collect", "collector-status"):
        from .collector import Collector, load_config
        config, nodes = load_config(args.config)
        store.ensure_schema()
        collector = Collector(store, settings, config, nodes)
        if args.command == "collect":
            collector.run(args.once)
        else:
            print(json.dumps(collector.report(args.start, args.end)))
    elif args.command == "publish":
        from .sources import publish_manifest
        print(json.dumps({"images": publish_manifest(store, settings, args.manifest, args.sha256,
                                                     args.cache, args.replay_id)}))
    elif args.command == "watch":
        from .sources import watch_index
        watch_index(store, settings, args.index, args.cache, args.once)
    elif args.command == "worker":
        from .worker import FixtureDetector, YoloDetector, work
        if args.fixture == bool(args.detector_config):
            parser.error("choose exactly one of --fixture and --detector-config")
        if not 1 <= args.batch_size <= 256:
            parser.error("batch-size must be in [1,256]")
        detector = FixtureDetector() if args.fixture else YoloDetector(args.detector_config, args.cohort)
        if args.expected_detector_id and detector.detector_id != args.expected_detector_id:
            raise ValueError('WORKER_POOL_DETECTOR_ID_MISMATCH')
        if args.detector_report_output:
            if args.fixture:
                parser.error('GPU runtime report requires --detector-config')
            from pathlib import Path
            from .backup_bundle import save_json
            Path(args.detector_report_output).parent.mkdir(parents=True, exist_ok=True)
            save_json(args.detector_report_output, detector.runtime_report)
        from .store import WorkerStore
        worker_store = WorkerStore(settings.database_url)
        try:
            work(worker_store, settings, detector, args.cache, args.batch_size, args.once,
                 args.cache_max_bytes, args.start_at, args.group_suffix, args.max_batches, args.download_workers,
                 args.worker_id, args.captured_after)
        finally:
            worker_store.close()
    elif args.command == "detector-info":
        from .worker import YoloDetector
        report = YoloDetector(args.config, args.cohort).runtime_report
        if args.output:
            from .backup_bundle import save_json
            save_json(args.output, report)
        print(json.dumps(report))
    elif args.command == "stream":
        from .streaming import run_stream
        run_stream(store, settings, args.available_now)
    elif args.command == "forecast":
        import torch
        from .bundles import Bundle
        from .forecast import run_many
        torch.set_num_threads(settings.forecast_threads)
        run_many(store, settings, [Bundle(path, args.device, args.allow_fixture)
                                  for path in [args.bundle, *args.additional_bundle]], args.once)
    elif args.command == "export-bundle":
        from .bundles import export_bundle
        result = export_bundle(args.dataset, args.checkpoint, args.kind, args.detector_id,
                               args.output, args.bootstrap_at)
        print(json.dumps({k: result[k] for k in ("model_id", "graph_id", "kind", "bootstrap_clock")}))
    elif args.command == "import-counts":
        from .contracts import CountEvent, digest
        from .sources import manifest_rows
        # Import committed/selected outputs only, never all retry attempt files.
        n = 0
        for row in manifest_rows(args.parquet):
            good = row["status"] == "ok"
            event = CountEvent(
                event_id=digest([row["source_image_id"], args.detector_id]),
                image_id=row["source_image_id"], camera_id=str(row["camera_id"]),
                captured_at=row["observed_at"], detector_id=args.detector_id,
                status="ok" if good else "error",
                counts=[row[k] for k in ("count_2wheel", "count_bus", "count_car", "count_truck")] if good else None,
                error=None if good else row.get("error_code") or "INFERENCE_ERROR",
                max_det_reached=bool(row.get("max_det_reached", False)),
            )
            with store.connect() as conn:
                n += int(store.enqueue(conn, settings.lane, "count:" + event.event_id, settings.topic("counts"),
                                       event.camera_id, event.model_dump(mode="json")))
        print(json.dumps({"queued_counts": n}))
    elif args.command == "archive":
        from .lake import export_once
        while True:
            print(json.dumps({"archived": export_once(store, settings)}), flush=True)
            if args.once:
                return
            time.sleep(30)
    elif args.command == "replay-counts":
        from .contracts import CountEvent
        from .sources import manifest_rows
        n = 0
        for row in manifest_rows(args.parquet):
            event = CountEvent.model_validate_json(row["payload"])
            with store.connect() as conn:
                replay_key = "replay-count:" + args.replay_id + ":" + event.event_id
                n += int(store.enqueue(conn, settings.lane, replay_key, settings.topic("counts"),
                                       event.camera_id, event.model_dump(mode="json")))
        print(json.dumps({"queued_counts": n}))
    elif args.command == "sync-lake":
        from huggingface_hub import HfApi
        if not args.bucket.startswith("hf://buckets/"):
            parser.error("--bucket must start with hf://buckets/")
        HfApi().sync_bucket(source=settings.lake_dir, dest=args.bucket,
                           delete=False, dry_run=args.dry_run)
    elif args.command == "fixture":
        from .fixtures import make_fixture
        m = make_fixture(args.output, args.nodes, args.kind)
        print(json.dumps({"fixture": True, "nodes": len(m["node_ids"]), "model_id": m["model_id"]}))


if __name__ == "__main__":
    main()
