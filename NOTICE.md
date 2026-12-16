# Model and counting implementations

Các file `src/traffic_platform/models/{stgcn,dcrnn,graphwavenet}.py` được sao chép nguyên trạng
từ repo khóa luận `traffic_inference`, commit `1cc0f34`, để giữ cấu trúc checkpoint.
`roi.py` dùng cùng bộ quy tắc ROI, chỉ thay exception import để repo chạy độc lập.

- STGCN: Yu et al., IJCAI 2018, https://arxiv.org/abs/1709.04875.
- DCRNN: Li et al., ICLR 2018, https://arxiv.org/abs/1707.01926.
- Graph WaveNet: Wu et al., IJCAI 2019, https://arxiv.org/abs/1906.00121.
  Attribution/license được giữ ở `src/traffic_platform/models/GRAPHWAVENET_LICENSE.txt`.

Không kèm trained weights hay bộ ROI được tự tạo. Quyền sử dụng Ultralytics và các model artifacts
tuân theo license của dependencies và nguồn tương ứng.

# DSTFGCN experiment

The added DSTFGCN architecture is an independent implementation referencing
Pan et al., Neural Networks 201 (2026), 108989, DOI 10.1016/j.neunet.2026.108989;
author repository https://github.com/SYLan2019/DSTFGCN at commit
85d8659ad04782611356a1a959dcbca07025a3b1. Author source is not vendored or shipped
in the GPU package; no LICENSE file was present in the referenced checkout.
The implementation supports minute timestamps, longer windows and four outputs;
see docs/experiments/DSTFGCN_28.md for architecture parity and protocol changes.
Shared data/metric helpers come from this project's own earlier forecasting code.

# MTGNN experiment

The MTGNN backbone in `src/traffic_platform/models/mtgnn_vendor/{net,layer}.py`
is vendored from https://github.com/nnzhan/MTGNN at commit
f811746fa7022ebf336f9ecd2434af5f365ecbf6, MIT license. The complete original
license is retained in `mtgnn_vendor/LICENSE`. The only changes within those
files are attribution/lint comments and a relative import.
Reference: Wu et al., Connecting the Dots: Multivariate Time Series Forecasting
with Graph Neural Networks, KDD 2020, https://arxiv.org/abs/2005.11650.
The platform adapter adds four-target minute windows, device-safe buffers and
deterministic evaluation graph selection. See docs/experiments/MTGNN_28.md.
