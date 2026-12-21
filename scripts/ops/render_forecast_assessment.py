#!/usr/bin/env python3
"""Render measured assessment JSON into thesis tables, figures and a Vietnamese report."""

import argparse
import csv
import hashlib
import json
from pathlib import Path


NAMES = {'stgcn': 'STGCN', 'dcrnn': 'DCRNN', 'graphwavenet': 'Graph WaveNet',
         'persistence_repaired_input': 'Persistence (causal input)', 'seasonal_train_only': 'Seasonal (train only)'}
CLASSES = ['2-wheel vehicles', 'bus', 'car', 'truck', 'total_vehicles']


def read(path):
    return json.loads(path.read_text())


def fmt(value, digits=2):
    return f'{value:.{digits}f}' if value is not None else '—'


def csv_file(path, rows):
    with path.open('w', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def table(headers, rows):
    return '\n'.join(['| ' + ' | '.join(headers) + ' |', '| ' + ' | '.join(['---'] * len(headers)) + ' |',
                      *['| ' + ' | '.join(map(str, row)) + ' |' for row in rows]])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', required=True)
    args = parser.parse_args()
    root = Path(args.output)
    historical = read(root / 'historical-evaluation.json')
    vps = root / 'vps/measurements'
    service, cpu = read(vps / 'service-replay.json'), read(vps / 'cpu-prediction.json')
    live = read(vps / 'live-evaluation.json')
    host, runtime = read(root / 'vps/host-context.json'), read(vps / 'vps-benchmark.json')
    api_local, api_public = read(vps / 'local-api.json'), read(root / 'public-api.json')
    methods = {**historical['models'], **historical['baselines']}
    rows, per_camera = [], []
    for method, result in methods.items():
        for h, classes in result['horizons_minutes'].items():
            for cls, metric in classes.items():
                rows.append({'method': method, 'horizon_minutes': int(h), 'class': cls, **metric})
        for camera, horizons in result['by_camera'].items():
            for h, classes in horizons.items():
                for cls, metric in classes.items():
                    per_camera.append({'method': method, 'camera_id': camera, 'horizon_minutes': int(h),
                                       'class': cls, **metric})
    csv_file(root / 'historical-metrics.csv', rows)
    csv_file(root / 'historical-per-camera.csv', per_camera)
    live_rows = []
    for kind, model in live['models'].items():
        for scope in ('all_matured', 'issued_before_target'):
            for h in ('15', '30', '60'):
                for cls, metric in model[scope]['horizons_minutes'][h].items():
                    deadline = model['deadlines'][h]
                    live_rows.append({'model': kind, 'scope': scope, 'horizon_minutes': int(h), 'class': cls,
                                      **metric, 'matured_forecasts': deadline['matured_forecasts'],
                                      'possible_camera_targets': deadline['possible_camera_targets'],
                                      'issued_after_target_fraction': deadline['issued_after_target_fraction']})
    csv_file(root / 'live-metrics.csv', live_rows)
    latency = []
    for kind in historical['models']:
        for stage, record in [('predict', cpu[kind]['warm']), ('service', service['models'][kind])]:
            latency.append({'scope': stage, 'model': kind, 'concurrency': 1, 'errors': 0, **record})
    for label, api in [('local_api', api_local), ('public_api', api_public)]:
        for scenario in api['scenarios']:
            latency.append({'scope': label + '_' + scenario['profile'], 'model': 'graphwavenet',
                            'concurrency': scenario['concurrency'], 'errors': scenario['errors'], **scenario['http_ms']})
    csv_file(root / 'latency-summary-ms.csv', latency)
    resources = [json.loads(line) for line in (root / 'vps/host-resource-samples.jsonl').read_text().splitlines()]
    available = [int(next(line for line in r['meminfo'].splitlines() if line.startswith('MemAvailable:')).split()[1])
                 / 1024 for r in resources]
    resource_summary = {'samples': len(resources), 'min_host_available_mib': min(available),
                        'max_host_load_one_minute': max(r['loadavg'][0] for r in resources),
                        'min_free_disk_gib': min(r['free_disk_bytes'] for r in resources) / 1024**3,
                        'benchmark_peak_rss_mib': runtime['peak_rss_kib'] / 1024}
    (root / 'resource-summary.json').write_text(json.dumps(resource_summary, indent=2) + '\n')

    import matplotlib
    matplotlib.use('Agg')
    import matplotlib.pyplot as plt
    import numpy as np
    plt.rcParams.update({'font.family': 'DejaVu Sans', 'font.size': 10, 'axes.spines.top': False,
                         'axes.spines.right': False, 'figure.dpi': 140})
    figures = root / 'figures'
    figures.mkdir(exist_ok=True)
    def save(fig, name):
        fig.tight_layout()
        for suffix in ('png', 'svg', 'pdf'):
            fig.savefig(figures / (name + '.' + suffix), bbox_inches='tight')
        plt.close(fig)
    fig, ax = plt.subplots(figsize=(9, 4.6))
    for method, result in methods.items():
        ax.plot(range(1, 61), [result['horizons_minutes'][str(h)]['total_vehicles']['mae'] for h in range(1, 61)],
                label=NAMES[method], linestyle='--' if method in historical['baselines'] else '-')
    ax.set(xlabel='Forecast lead (minutes)', ylabel='MAE (mean vehicles in ROI)', title='28 cameras · chronological held-out test')
    ax.grid(alpha=.2)
    ax.legend(ncol=2, fontsize=9)
    save(fig, 'historical-mae-by-lead')
    fig, axes = plt.subplots(1, 3, figsize=(12, 7), sharey=True)
    nodes = list(historical['models']['stgcn']['by_camera'])
    heat = []
    for kind in historical['models']:
        heat.append(np.array([[historical['models'][kind]['by_camera'][node][str(h)]['total_vehicles']['mae']
                               if historical['models'][kind]['by_camera'][node][str(h)]['total_vehicles']['mae'] is not None
                               else np.nan for h in (15, 30, 60)] for node in nodes]))
    vmax = np.nanmax(heat)
    for ax, (kind, values) in zip(axes, zip(historical['models'], heat)):
        image = ax.imshow(values, aspect='auto', cmap='YlOrRd', vmin=0, vmax=vmax)
        ax.set(title=NAMES[kind], xticks=[0, 1, 2], xticklabels=['15m', '30m', '60m'])
        ax.set_yticks(range(len(nodes)), [node[-8:] for node in nodes], fontsize=7)
        for (i, j), value in np.ndenumerate(values):
            ax.text(j, i, f'{value:.1f}' if np.isfinite(value) else 'NA', ha='center', va='center', fontsize=6,
                    color='white' if value > vmax * .65 else 'black')
    fig.subplots_adjust(right=.88, wspace=.15)
    color_axis = fig.add_axes([.91, .15, .02, .7])
    fig.colorbar(image, cax=color_axis, label='MAE')
    for suffix in ('png', 'svg', 'pdf'):
        fig.savefig(figures / ('historical-camera-mae.' + suffix), bbox_inches='tight')
    plt.close(fig)
    fig, ax = plt.subplots(figsize=(8, 4.5))
    x = np.arange(3)
    for delta, label, values in [(-.18, 'Bundle.predict P95', [cpu[k]['warm']['p95'] for k in historical['models']]),
                                 (.18, 'Full service tick P95', [service['models'][k]['p95'] for k in historical['models']])]:
        bars = ax.bar(x + delta, values, width=.34, label=label)
        ax.bar_label(bars, fmt='%.1f', padding=3)
    ax.set(xticks=x, xticklabels=[NAMES[k] for k in historical['models']], ylabel='Milliseconds',
           title='Actual VPS CPU · 28 nodes × 60 forecast leads · batch 1')
    ax.grid(axis='y', alpha=.2)
    ax.legend()
    save(fig, 'forecast-latency')
    fig, ax = plt.subplots(figsize=(9, 4.5))
    for label, api in [('VPS loopback', api_local), ('Operator → public HTTPS', api_public)]:
        for profile in ('one_camera_h15', 'whole_graph_h60'):
            selected = [r for r in api['scenarios'] if r['profile'] == profile]
            ax.plot([r['concurrency'] for r in selected], [r['http_ms']['p95'] for r in selected], marker='o',
                    label=label + ' · ' + profile)
    ax.set(xlabel='Concurrent persistent connections', ylabel='HTTP P95 (ms)',
           title='Authenticated reads of saved forecasts · bounded offered load', xticks=[1, 4, 8])
    ax.grid(alpha=.2)
    ax.legend(fontsize=8)
    save(fig, 'api-latency')

    accuracy_rows = [[NAMES[k], *[fmt(m['horizons_minutes'][str(h)]['total_vehicles']['mae']) for h in (15, 30, 60)],
                      fmt(m['mean_total_mae_15_30_60'])] for k, m in methods.items()]
    timing_rows = [[NAMES[k], fmt(cpu[k]['warm']['p50']), fmt(cpu[k]['warm']['p95']),
                   fmt(service['models'][k]['p50']), fmt(service['models'][k]['p95']),
                   fmt(service['models'][k]['p99'])] for k in historical['models']]
    api_rows = [[label, r['profile'], r['concurrency'], r['offered_rps'], fmt(r['completed_rps']),
                 fmt(r['http_ms']['p50']), fmt(r['http_ms']['p95']), fmt(r['http_ms']['p99']),
                 fmt(r['queue_ms']['p95']), r['errors']]
                for label, api in [('VPS', api_local), ('Public HTTPS', api_public)] for r in api['scenarios']]
    live_table = [[NAMES[k], h, m['all_matured']['horizons_minutes'][str(h)]['total_vehicles']['n'],
                   fmt(m['all_matured']['horizons_minutes'][str(h)]['total_vehicles']['mae']),
                   m['issued_before_target']['horizons_minutes'][str(h)]['total_vehicles']['n'],
                   fmt(m['issued_before_target']['horizons_minutes'][str(h)]['total_vehicles']['mae']),
                   fmt(100 * m['deadlines'][str(h)]['issued_after_target_fraction'])
                   if m['deadlines'][str(h)]['issued_after_target_fraction'] is not None else '—']
                  for k, m in live['models'].items() for h in (15, 30, 60)]
    origin_latency = live['origin_to_issued_seconds']
    label_counts = [historical['models']['stgcn']['horizons_minutes'][str(h)]['total_vehicles']['n'] for h in (15, 30, 60)]
    report = f'''# Đánh giá dự báo và benchmark hệ thống 28 camera

Đã đánh giá ba checkpoint đóng băng, không train lại; đã đo trực tiếp trên VPS đang vận hành. Kết quả độ chính xác và thời gian tính toán có đủ bằng chứng bên dưới. **Chưa thể nghiệm thu realtime**: tại snapshot {live['as_of']}, dữ liệu dự báo mới nhất đã cũ {fmt(live['pipeline_age_seconds']['latest_forecast'] / 60)} phút. API trả nhanh không chứng minh dữ liệu còn mới.

## 1. Kết quả trên tập test lịch sử

{table(['Phương pháp', 'MAE 15 phút', 'MAE 30 phút', 'MAE 60 phút', 'Trung bình 3 mốc'], accuracy_rows)}

Đơn vị là **số xe trung bình xuất hiện trong ROI**; đây không phải lưu lượng xe đi qua một mặt cắt trong một phút. Nhãn là counts YOLO đã aggregate, chưa phải nhãn đếm thủ công.

Graph WaveNet có MAE thấp nhất ở 15 phút trong ba model; STGCN có trung bình ba mốc thấp hơn một chút. **Ở 60 phút, baseline seasonal có MAE thấp hơn cả ba model**. Không dùng kết quả test này để chỉnh tham số hoặc chọn lại checkpoint. Checkpoint đã chọn trước đó bằng validation; báo cáo giữ nguyên lựa chọn đó.

![Sai số theo thời gian dự báo](figures/historical-mae-by-lead.png)

Tập dữ liệu: `{historical['dataset_id']}`; SHA256 NPZ `{historical['dataset_sha256']}`. Chia train/validation/test theo thời gian, không shuffle qua ranh giới. Test indices `[{historical['test_split'][0]},{historical['test_split'][1]})`; mọi nhãn tương lai của cửa sổ phải nằm trọn trong test. History 60 phút, dự báo 60 phút cho toàn bộ 28 camera và bốn nhóm phương tiện trong một lần forward.

Có {historical['possible_windows']} origin khả dĩ; chấm đủ **{historical['test_windows']} cửa sổ** có ít nhất một nhãn tương lai đủ điều kiện, loại {historical['windows_without_any_scoreable_future_label']} cửa sổ hoàn toàn không có nhãn. Tại mốc 15/30/60 phút có lần lượt **{' / '.join(f'{n:,}'.replace(',', '.') for n in label_counts)}** nhãn camera–thời điểm hợp lệ. Mỗi thời điểm được chấm với đúng horizon của nó; các cửa sổ chồng lấn có tương quan, không coi đây là hàng chục nghìn mẫu độc lập để suy diễn khoảng tin cậy.

Mask giữ nhãn 0 thật; bỏ nhãn thiếu hoặc được impute. MAE/RMSE/WAPE gồm số 0 thật; MAPE chỉ tính nhãn dương và ghi riêng mẫu số. Total MAE tính sau khi cộng bốn nhóm xe. Baseline persistence lấy giá trị cuối của input đã sửa nhân quả; seasonal dùng profile fit trên train, cùng mask và cùng origin với ba model. Scaler, node order, graph, checksum dataset và tham số checkpoint đã được đối chiếu. Mọi nhãn, kể cả label chất lượng thấp, đều không được giả thành 0.

Metric đầy đủ cả 60 horizon và từng nhóm xe: [historical-metrics.csv](historical-metrics.csv). Từng camera: [historical-per-camera.csv](historical-per-camera.csv). JSON chứa provenance và coverage: [historical-evaluation.json](historical-evaluation.json).

![Sai số từng camera](figures/historical-camera-mae.png)

## 2. Thời gian forecast trên VPS thật

VPS có {host['host_cpus']} vCPU; bộ benchmark giới hạn **1 CPU, 640 MiB RAM**, một thread Torch, batch 1; các service production vẫn chạy. Image `{host['image']}`, digest `{host['image_id']}`; Torch `{runtime['torch']}`, Python `{runtime['python']}`. Forecast production cũng cấu hình một thread. Đây là phép đo cùng tải nền thực tế, không phải thông lượng cực đại của máy trống.

{table(['Model', 'Predict P50 ms', 'Predict P95 ms', 'Service P50 ms', 'Service P95 ms', 'Service P99 ms'], timing_rows)}

`Bundle.predict`: input construction, normalization layout, forward, inverse scaling, clamp và checksum; mỗi model 10 warmup và 100 mẫu đo. Load bundle và prediction đầu tiên được ghi riêng trong JSON.

`Service tick`: chạy đúng `forecast.run_once`, gồm đọc PostgreSQL, preprocessing nhân quả, dự báo, ghi input archive, forecast/state và commit transaction. Đo **50 origin mới/model**, sau một origin tái dựng cold và năm warmup. Replay tổng cộng **{service['persisted_forecasts']} forecast mới** trong database test riêng đã xóa sau khi đo; mỗi mẫu bắt buộc `state=forecast` và origin mới, không tính cache hit. Không insert/update forecast production.

Một vòng ba model tuần tự: P50 **{fmt(service['all_three_cycle_ms']['p50'])} ms**, P95 **{fmt(service['all_three_cycle_ms']['p95'])} ms**, P99 **{fmt(service['all_three_cycle_ms']['p99'])} ms**. Điều này cho thấy chi phí forecast 28 camera thấp hơn chu kỳ một phút trong điều kiện đo; không chứng minh toàn pipeline đạt realtime hoặc chứng minh khả năng xử lý graph 144 camera.

![Thời gian forecast](figures/forecast-latency.png)

Raw samples: [cpu-prediction-samples.csv](vps/measurements/cpu-prediction-samples.csv), [service-replay-samples.csv](vps/measurements/service-replay-samples.csv). Cold reconstruction được tách trong [service-replay.json](vps/measurements/service-replay.json); không trộn vào phân vị steady-state.

## 3. API trả kết quả nhanh đến đâu

API đọc dự báo đã lưu; request không kích hoạt model. Đo HTTP/1.1 keepalive với auth, TLS public được xác minh, warmup kết nối được tách riêng. Mỗi kịch bản 120 request; giới hạn local 20 RPS, public 10 RPS. Cột concurrency là số kết nối tối đa; không diễn giải completed RPS của bài có giới hạn này thành công suất tối đa.

{table(['Đường đo', 'Payload', 'Kết nối', 'Offered RPS', 'Completed RPS', 'P50 ms', 'P95 ms', 'P99 ms', 'Queue P95 ms', 'Lỗi'], api_rows)}

`one_camera_h15`: một camera và horizon 15 phút. `whole_graph_h60`: đủ 28 camera × 60 horizon × 4 lớp. Public được đo từ máy operator qua `https://hcmtraffic.duckdns.org`, có ảnh hưởng đường truyền Internet. **Payload toàn graph có thể tích hàng chờ khi offered RPS cao hơn completed RPS**, dù mọi request cuối cùng đều trả 200. Vì vậy phải đọc cả Queue P95 và completed RPS; không lấy HTTP P95 đơn lẻ để cam kết trải nghiệm người dùng dưới tải đó. Thời gian từ lịch phát request đến nhận đủ response (`end_to_end_ms`) và kích thước payload lưu riêng trong raw CSV.

![Độ trễ API](figures/api-latency.png)

## 4. Kiểm chứng online và deadline dự báo

Snapshot chỉ đọc repeatable-read lúc **{live['as_of']}**, khoảng đánh giá từ **{live['since']}**. Chấm forecast bất biến đã phát hành với revision nhãn phút hợp lệ mới nhất trong cùng snapshot. Chỉ chấm target đã tới hạn; label thiếu hoặc chưa đủ chất lượng không được bù. Kết quả online là một phiên live ngắn, khác phân phối và coverage của tập test lịch sử.

{table(['Model', 'Horizon', 'N tất cả', 'MAE tất cả', 'N phát đúng hạn', 'MAE đúng hạn', '% phát sau target'], live_table)}

MAE tất cả gồm những dự báo phát hành muộn. **Chỉ cột phát đúng hạn mới chứng minh dự báo đã tồn tại trước thời điểm cần dự đoán.** Lead sử dụng thực tế = `origin + horizon × 60 − issued_at`. Nếu giá trị không dương thì target đã qua khi forecast được phát hành; không được gọi đó là dự báo realtime.

Độ trễ từ origin đến issued_at: P50 **{fmt(origin_latency['p50'] / 60 if origin_latency['p50'] is not None else None)} phút**, P95 **{fmt(origin_latency['p95'] / 60 if origin_latency['p95'] is not None else None)} phút**. `issued_at` hiện dùng timestamp bắt đầu transaction, không phải timestamp commit; số liệu này có thể đánh giá thấp độ trễ phát hành bằng thời gian transaction. `minute_features.updated_at` là revision mới nhất, không phải lần materialize đầu tiên. Không dùng hai trường này để khẳng định latency từng stage chính xác tuyệt đối.

Tại snapshot: ảnh mới nhất `{live['pipeline_utc']['latest_image']}`; count theo capture mới nhất `{live['pipeline_utc']['latest_count_capture']}`; minute mới nhất `{live['pipeline_utc']['latest_minute']}`; forecast mới nhất `{live['pipeline_utc']['latest_forecast']}`. Đây là ảnh chụp trạng thái tại thời điểm đo, không suy diễn trạng thái hiện tại từ ảnh chụp cũ.

Chi tiết coverage, deadline, độ trễ capture → count và revision: [live-evaluation.json](vps/measurements/live-evaluation.json), [live-metrics.csv](live-metrics.csv). Snapshot nhãn/prediction thô nằm trên VPS và được sao lưu mã hóa; không cần tải toàn bộ dữ liệu về máy cá nhân.

## 5. Tài nguyên, phạm vi nghiệm thu và cách chạy lại

Trong {resource_summary['samples']} mẫu tài nguyên: RAM khả dụng thấp nhất **{fmt(resource_summary['min_host_available_mib'])} MiB**; RSS đỉnh benchmark **{fmt(resource_summary['benchmark_peak_rss_mib'])} MiB**; load một phút cao nhất **{fmt(resource_summary['max_host_load_one_minute'])}**; disk trống thấp nhất **{fmt(resource_summary['min_free_disk_gib'])} GiB**. Log [host-resource-samples.jsonl](vps/host-resource-samples.jsonl) giữ Docker CPU/RAM của API, forecast, PostgreSQL và benchmark.

- Hoàn thành: accuracy test ba model và hai baseline; kiểm chứng checkpoint; benchmark CPU, service thật qua PostgreSQL test, API loopback và public; online accuracy có coverage và deadline.
- Chưa đạt nghiệm thu realtime: dữ liệu live đang cũ tại snapshot. Cần khôi phục/duy trì đầu vào và xử lý độ trễ upstream rồi chạy lại online audit/soak. Model forward nhanh không bù được ảnh hoặc counts đến muộn.
- Không có retraining, không thay GPU, không reset consumer group, không can thiệp luồng 138 camera.
- Không đo tải 144 camera: ba checkpoint hiện có graph cố định 28 node. Không nhân tuyến tính kết quả này để cam kết công suất một graph khác.

Hướng dẫn chạy lại: [FORECAST_EVALUATION_RUNBOOK.md](../../../docs/FORECAST_EVALUATION_RUNBOOK.md). Báo cáo không tự chọn lại model bằng test và không tự thay đổi luồng production.
'''
    (root / 'REPORT.md').write_text(report)
    baseline = {'schema_version': 1, 'scope': 'frozen 28-camera forecast accuracy and bounded CPU/API benchmark',
                'historical_dataset_id': historical['dataset_id'], 'test_windows': historical['test_windows'],
                'training_repeated': False, 'test_total_mae': {
                    name: {str(h): value['horizons_minutes'][str(h)]['total_vehicles']['mae'] for h in (15, 30, 60)}
                    for name, value in methods.items()},
                'model_ids': runtime['model_ids'], 'vps_image_id': host['image_id'],
                'benchmark_source_sha256': runtime['benchmark_source_sha256'],
                'vps_benchmark_completed_at': runtime['completed_at'],
                'service_latency_ms': service['models'], 'three_model_cycle_ms': service['all_three_cycle_ms'],
                'live_snapshot_as_of': live['as_of'], 'live_latest_forecast_age_seconds': live['pipeline_age_seconds']['latest_forecast'],
                'gates': {'historical_accuracy_completed': True, 'cpu_service_benchmark_completed': True,
                          'public_api_benchmark_completed': True,
                          'owned_test_database_removed': service.get('owned_test_database_removed', False),
                          'realtime_acceptance': False,
                          'realtime_reason': 'Live snapshot has stale inputs/forecasts and forecasts issued after target times'},
                'report': root.as_posix() + '/REPORT.md', 'cloud_receipt': root.as_posix() + '/cloud-receipt.json'}
    Path('docs/baselines/forecast-assessment-20261220.json').write_text(json.dumps(baseline, indent=2) + '\n')
    artifacts = {p.relative_to(root).as_posix(): {'bytes': p.stat().st_size,
                  'sha256': hashlib.sha256(p.read_bytes()).hexdigest()}
                 for p in root.rglob('*') if p.is_file() and p.name not in ('checksums.json', 'cloud-receipt.json')}
    (root / 'checksums.json').write_text(json.dumps(artifacts, indent=2, sort_keys=True) + '\n')
    print(json.dumps({'report': str(root / 'REPORT.md'), 'artifacts': len(artifacts)}))


if __name__ == '__main__':
    main()
