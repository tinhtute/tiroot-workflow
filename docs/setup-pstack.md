# Cài Tiroot Workflow với Hermes, PStack và T3 Code

SLP chạy kiểm thử offline bằng Python stdlib. PStack là plugin kỹ năng cho Hermes, không phải thư viện Python của SLP. T3 Code chạy worker riêng. Clone repo không tự bật dispatch, cron hay gửi Telegram.

## 1. Chuẩn bị

Cài [Hermes Agent](https://hermes-agent.nousresearch.com/docs), Git và Python (máy tham chiếu dùng Python 3.14). Dùng đúng tài khoản và profile Hermes. Dùng SSH key của máy mới, không sao chép deploy key từ server.

```sh
git clone -b master git@github.com:tinhtute/tiroot-workflow.git
cd tiroot-workflow
python3 --version
hermes --version
hermes plugins list --user --plain
```

## 2. PStack

Nếu chưa có plugin, xem [mã nguồn](https://github.com/Cloeille/pstack/tree/d9454cc1ecba5f28b136deacdfe2df959cf7cdec) rồi cài bản tham chiếu 0.3.1 theo commit cố định:

```sh
hermes plugins install pstack --ref d9454cc1ecba5f28b136deacdfe2df959cf7cdec --enable
```

Nếu đã cài nhưng chưa bật, dùng `hermes plugins enable pstack`. Không ghi đè `skills.external_dirs`. Kiểm tra:

```sh
hermes plugins list --enabled --plain | grep -i pstack
PSTACK="${HERMES_HOME:-$HOME/.hermes}/plugins/pstack"
git -C "$PSTACK" rev-parse HEAD
python3 - "$PSTACK" <<'PY'
from pathlib import Path
import sys
skills = {f.parent.name for f in (Path(sys.argv[1]) / 'skills').glob('*/SKILL.md')}
required = {'setup-pstack','poteto-mode','architect','interrogate','reflect','principle-prove-it-works'}
print(len(skills), 'skills')
if required - skills:
    raise SystemExit(sorted(required - skills))
PY
```

Bản tham chiếu có 52 skill. Mở phiên Hermes mới, yêu cầu nạp `pstack:poteto-mode` để kiểm tra khả năng sử dụng. Nếu gateway chưa nhận plugin, chủ máy chạy `/restart` khi không còn tác vụ quan trọng. Để tắt plugin dùng `hermes plugins disable pstack`.

## 3. Phân biệt hai loại worker

- Hermes: yêu cầu chạy `pstack:setup-pstack` để chọn model và reasoning cho delegate. Xem `hermes config get delegation` tại máy, không chia sẻ output chưa lọc. Thay đổi này áp dụng cho cả profile, không chỉ SLP.
- T3 Code: xem [hướng dẫn T3](t3-usage.md) và [giao thức](t3-v1.md). Máy tham chiếu dùng Pi, Mistral `deepseek-v4-1-flash-1017`, effort `max`. Kiểm tra model khả dụng trước khi chọn. Không tự chuyển worker sang máy khác.

```sh
t3 environment name
t3 status
pi --list-models
t3 thread list --project .
```

Lệnh cuối yêu cầu repo đã được đăng ký trong T3. Nếu chưa, xác nhận đúng máy và thư mục trước khi dùng `t3 project add "$PWD"`. Bật provider Pi cho project. Không đưa credential, file profile, SQLite hoặc log thật vào Git.

## 4. Kiểm thử offline

```sh
unset SLP_T3_LIVE SLP_T3_PILOT SLP_T3_LIVE_THREAD
python3 -m unittest discover -s tests -q
```

Kiểm tra số test bị bỏ qua. Kết quả offline không chứng minh đã kết nối T3 thật, Harison hay Telegram. Xem lại các đường dẫn và allowlist theo máy trước khi kích hoạt. Không tự bật live trên máy mới.
