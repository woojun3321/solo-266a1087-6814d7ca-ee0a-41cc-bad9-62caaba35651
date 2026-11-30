"""外存归并排序引擎。

把一份乱序的请求日志 CSV 按 UTC 毫秒时间戳排成时间线：

- 稳定排序：同一毫秒的记录沿用原 CSV 中的先后顺序（用全局序号做次序键）。
- 内存受限：任何时刻内存中保留的记录条数不超过 mem_limit
  （分块阶段每块 <= mem_limit 条；归并阶段 输入缓冲 + 堆 合计 <= mem_limit 条）。
- 工作文件字节受限：所有有序分段和待发布的最终结果都算工作文件，
  写入前逐一核算，累计占用不得超过 byte_limit；原始 CSV 单独存放，不计入。
- 配额以“已写入磁盘的字节 + 已获准但尚未写入的字节”为准：写入前先登记
  reserved，落盘后再转为 used。下调 byte_limit 时只要新上限不小于这两部分
  之和就接受，否则保留原上限并给出原因。
- 空间不足时暂停（status=paused），暂停提示与实际用量来自同一次工作目录
  扫描，并给出下一次写入所需的最低上限；调高 byte_limit 后自动继续；
  已写完且仍需要的有序分段保留在磁盘上直接复用，不重算。
- 所有磁盘 I/O 都在锁外进行，写分段或写归并结果期间仍可查询状态、调整限制。
"""

import csv
import heapq
import io
import os
import threading
from collections import deque

STATUS_RUNNING = "running"
STATUS_PAUSED = "paused"
STATUS_DONE = "done"
STATUS_ERROR = "error"

FAN_CAP = 64                 # 单轮归并最多打开的输入分段数（文件句柄保护）
FLUSH_BYTES = 128 * 1024     # 归并输出缓冲的刷新阈值
MIN_MEM_LIMIT = 16           # 归并至少需要 2 路输入，内存下限设得再小也没有意义

# 自动识别时间戳列时依次尝试的表头名（小写）
TS_CANDIDATES = (
    "timestamp_ms", "timestamp", "ts", "time_ms", "time",
    "event_time", "datetime", "created_at", "epoch_ms", "millis", "ms",
)


class Aborted(Exception):
    """任务被用户中止。"""


def dir_size(path):
    """目录下所有文件的实际占用字节数（仅供展示与暂停提示使用）。"""
    total = 0
    try:
        for entry in os.scandir(path):
            if entry.is_file():
                total += entry.stat().st_size
    except FileNotFoundError:
        pass
    return total


def parse_ts(value, where):
    """把字段值解析成 UTC 毫秒整数，失败时抛出带行号信息的 ValueError。"""
    if value is None:
        raise ValueError("%s 缺少时间戳列" % where)
    s = value.strip()
    try:
        return int(s)
    except ValueError:
        pass
    try:
        return int(float(s))
    except ValueError:
        raise ValueError("%s 的时间戳 %r 不是 UTC 毫秒整数" % (where, s))


def resolve_ts_idx(spec, header):
    """根据用户指定（列名或 0 起始序号）或表头自动识别时间戳列下标。"""
    spec = (spec or "").strip()
    if spec:
        if spec.isdigit():
            idx = int(spec)
            if header is not None and idx >= len(header):
                raise ValueError("时间戳列序号 %d 超出表头列数 %d" % (idx, len(header)))
            return idx
        if header is None:
            raise ValueError("无表头时，时间戳列请填写 0 起始的列序号")
        lower = [h.strip().lower() for h in header]
        name = spec.lower()
        if name in lower:
            return lower.index(name)
        raise ValueError("表头中找不到时间戳列 %r" % spec)
    if header:
        lower = [h.strip().lower() for h in header]
        for cand in TS_CANDIDATES:
            if cand in lower:
                return lower.index(cand)
    return 0


class RunReader:
    """顺序读取一个有序分段；读完后立即删除文件并释放其占用额度。

    分段文件每行 = [全局序号, 原始各列...]。
    注意：本类不在持有 SortJob.lock 时使用（读盘、删文件都在锁外）。
    """

    def __init__(self, job, path, buf_size, ts_idx, size):
        self.job = job
        self.path = path
        self.size = size
        self.ts_idx = ts_idx
        self.buf_size = buf_size
        self.f = open(path, "r", encoding="utf-8", newline="")
        self.reader = csv.reader(self.f)
        self.buf = deque()
        self.eof = False

    def next(self):
        """返回 (ts, seq, row)；分段读完时删除文件并返回 None。"""
        while not self.buf:
            if self.eof:
                self.close(delete=True)
                return None
            self._fill()
        return self.buf.popleft()

    def _fill(self):
        for _ in range(self.buf_size):
            try:
                row = next(self.reader)
            except StopIteration:
                self.eof = True
                break
            seq = int(row[0])
            ts = parse_ts(row[self.ts_idx + 1] if self.ts_idx + 1 < len(row) else None,
                          "分段 %s" % os.path.basename(self.path))
            self.buf.append((ts, seq, row))

    def close(self, delete=False):
        if not self.f.closed:
            self.f.close()
        if delete:
            self.job.release_file(self.path, self.size)



class SortJob:
    """一次排序任务：一次只排一份 CSV。状态机 running -> paused -> done/error。

    空间配额由两部分组成：
    - used：已经落盘的工作文件字节（所有写入/删除都经过这里核算）；
    - reserved：已获准但尚未写入磁盘的字节。
    任一时刻都保证 used + reserved <= byte_limit。磁盘 I/O 一律在锁外进行，
    所以写分段/写归并结果期间状态查询与限制调整不会被挡住。
    """

    def __init__(self, work_dir, upload_path, original_name,
                 has_header, ts_spec, mem_limit, byte_limit):
        self.work_dir = work_dir
        self.upload_path = upload_path
        self.original_name = original_name
        self.has_header = has_header
        self.ts_spec = ts_spec
        self.mem_limit = mem_limit
        self.byte_limit = byte_limit

        self.lock = threading.Condition()
        self.status = STATUS_RUNNING
        self.phase = "split"          # split -> merge -> done
        self.message = ""
        self.pause_needed = None      # 暂停时：下一次写入所需的最低字节上限
        self.pause_used = None        # 暂停时：与提示同一次扫描得到的实际占用
        self.abort_flag = False

        self.used = 0                 # 已落盘的工作文件字节
        self.reserved = 0             # 已获准、尚未写入的字节
        self.rows_in = 0              # 已读入的原始记录数
        self.rows_out = 0             # 归并阶段累计写出的记录数
        self.runs_created = 0
        self.merge_pass = 0
        self.runs = []                # 待归并分段 [{path, bytes, rows}]
        self.run_seq = 0
        self.header = None
        self.ts_idx = None
        self.result_entry = None
        self.thread = None

    # ---------- 供外部（Flask 线程）调用 ----------

    def set_limits(self, mem_limit=None, byte_limit=None):
        """调整限制。返回 (ok, reason)。

        下调 byte_limit 时，只要新上限足以容纳已有工作文件与已获准但尚未
        写入的字节就接受；否则保留原上限并返回原因。
        """
        with self.lock:
            if mem_limit is not None:
                self.mem_limit = mem_limit
            if byte_limit is not None:
                committed = self.used + self.reserved
                if byte_limit < committed:
                    return False, (
                        "新上限 %d B 不足以容纳已有工作文件 %d B 与已获准但尚未写入的 %d B"
                        "（合计 %d B），沿用原上限 %d B。"
                        % (byte_limit, self.used, self.reserved, committed,
                           self.byte_limit)
                    )
                self.byte_limit = byte_limit
            self.lock.notify_all()
        return True, ""

    def abort(self):
        with self.lock:
            self.abort_flag = True
            self.lock.notify_all()

    def snapshot(self):
        with self.lock:
            used_actual = self._scan()
            if self.status == STATUS_PAUSED and self.pause_used is not None:
                # 与暂停提示使用同一次读取的实际占用
                used_actual = self.pause_used
            return {
                "status": self.status,
                "phase": self.phase,
                "message": self.message,
                "pause_needed": self.pause_needed,
                "pause_used": self.pause_used,
                "mem_limit": self.mem_limit,
                "byte_limit": self.byte_limit,
                "used": self.used,
                "reserved": self.reserved,
                "used_actual": used_actual,
                "rows_in": self.rows_in,
                "rows_out": self.rows_out,
                "runs_created": self.runs_created,
                "runs_left": len(self.runs),
                "merge_pass": self.merge_pass,
                "original_name": self.original_name,
            }

    # ---------- 工作线程内部 ----------

    def _scan(self):
        """扫描工作目录得到实际字节数（调用方持有锁；只用于展示/暂停提示）。"""
        return dir_size(self.work_dir)

    def add_used(self, delta):
        """直接增减已落盘字节（删除分段时用 release_file）。"""
        with self.lock:
            self.used = max(0, self.used + delta)

    def commit_reserved(self, n):
        """把一批已成功写入磁盘的字节从 reserved 转为 used。"""
        with self.lock:
            self.reserved -= n
            self.used += n

    def release_reserved(self, n):
        """写入失败时撤销尚未落盘的配额。"""
        with self.lock:
            self.reserved -= n

    def release_file(self, path, size):
        """删除一个工作文件并立即释放其字节额度（I/O 在锁外）。"""
        try:
            os.remove(path)
        except FileNotFoundError:
            pass
        with self.lock:
            self.used = max(0, self.used - size)

    def wait_for_space(self, needed):
        """阻塞直到 needed 字节获得配额并登记为 reserved，然后返回。"""
        with self.lock:
            while True:
                if self.abort_flag:
                    raise Aborted()
                if self.used + self.reserved + needed <= self.byte_limit:
                    self.reserved += needed
                    if self.status == STATUS_PAUSED:
                        self.status = STATUS_RUNNING
                        self.pause_needed = None
                        self.pause_used = None
                        self.message = ""
                    return
                used_actual = self._scan()
                floor = used_actual + self.reserved + needed
                self.status = STATUS_PAUSED
                self.pause_needed = floor
                self.pause_used = used_actual
                self.message = (
                    "工作文件空间不足：实际占用 %d B（本次读取），已获准待写入 %d B，"
                    "下一次写入需 %d B；本次写入所需的最低字节上限为 %d B。"
                    "当前上限 %d B，调高后自动继续，已写好的有序分段会复用。"
                    % (used_actual, self.reserved, needed, floor, self.byte_limit)
                )
                self.lock.wait(timeout=1.0)

    def run(self):
        try:
            os.makedirs(self.work_dir, exist_ok=True)
            self._split()
            with self.lock:
                self.phase = "merge"
            self._merge_all()
            with self.lock:
                self.status = STATUS_DONE
                self.phase = "done"
                self.message = ""
        except Aborted:
            pass
        except Exception as exc:
            with self.lock:
                self.status = STATUS_ERROR
                self.message = "%s: %s" % (type(exc).__name__, exc)

    # ---------- 阶段一：分块排序，落盘成有序分段 ----------

    def _split(self):
        with open(self.upload_path, "r", encoding="utf-8-sig", newline="") as f:
            reader = csv.reader(f)
            first = next(reader, None)
            if first is None:
                raise ValueError("CSV 文件为空")
            if self.has_header:
                self.header = first
                self.ts_idx = resolve_ts_idx(self.ts_spec, self.header)
                rows_iter = reader
            else:
                self.ts_idx = resolve_ts_idx(self.ts_spec, None)
                rows_iter = _chain_first(first, reader)
            buf = []
            seq = 0
            for row in rows_iter:
                if not row:
                    continue
                lineno = seq + (2 if self.has_header else 1)
                ts = parse_ts(row[self.ts_idx] if self.ts_idx < len(row) else None,
                              "第 %d 行" % lineno)
                buf.append((ts, seq, row))
                seq += 1
                with self.lock:
                    self.rows_in = seq
                if len(buf) >= self.mem_limit:
                    self._flush_run(buf)
                    buf = []
            if buf:
                self._flush_run(buf)

    def _flush_run(self, buf):
        # 稳定排序：时间戳相同按全局序号，即原 CSV 中的先后顺序
        buf.sort(key=lambda t: (t[0], t[1]))
        sio = io.StringIO()
        w = csv.writer(sio, lineterminator="\n")
        for _ts, seq, row in buf:
            w.writerow([seq] + row)
        data = sio.getvalue().encode("utf-8")
        size = len(data)
        self.wait_for_space(size)           # 登记 reserved，必要时暂停
        with self.lock:
            path = os.path.join(self.work_dir, "run_%06d.csv" % self.run_seq)
        try:
            with open(path, "wb") as out:   # I/O 在锁外，期间仍可查询/调额
                out.write(data)
        except BaseException:
            self.release_reserved(size)
            raise
        self.commit_reserved(size)          # reserved -> used
        with self.lock:
            self.run_seq += 1
            self.runs.append({"path": path, "bytes": size, "rows": len(buf)})
            self.runs_created += 1

    # ---------- 阶段二：多路归并 ----------

    def _fan_in(self):
        """返回 (单轮归并路数, 每路缓冲条数)，保证 缓冲+堆 合计 <= mem_limit 条。"""
        mem = max(self.mem_limit, MIN_MEM_LIMIT)
        fan = max(2, min(FAN_CAP, mem // 2))
        buf = max(1, (mem - fan) // fan)
        return fan, buf

    def _merge_all(self):
        if not self.runs:
            # 只有表头（或全空行）的 CSV：仍产出一份结果文件
            out_path = os.path.join(self.work_dir, "result.csv")
            entry = _write_checked(
                self, out_path,
                self.header if self.header is not None else None, ())
            entry["rows"] = 0
            self.result_entry = entry
            return
        while True:
            with self.lock:
                fan, _ = self._fan_in()
                runs = list(self.runs)
                pending = len(runs)
            if pending <= fan:
                # 最后一轮：输出即待发布结果（同样算工作文件）
                entry = self._merge_group(runs, final=True)
                with self.lock:
                    self.runs = [entry]
                    self.result_entry = entry
                return
            group = runs[:fan]
            entry = self._merge_group(group, final=False)
            with self.lock:
                self.runs = self.runs[fan:] + [entry]

    def _merge_group(self, group, final):
        fan, buf_size = self._fan_in()
        readers = [RunReader(self, r["path"], buf_size, self.ts_idx, r["bytes"])
                   for r in group]
        if final:
            out_path = os.path.join(self.work_dir, "result.csv")
        else:
            with self.lock:
                out_path = os.path.join(self.work_dir,
                                        "run_%06d.csv" % self.run_seq)
        rows = 0
        try:
            if final and self.header is not None:
                head = self.header
            else:
                head = None

            def row_iter():
                nonlocal rows
                heap = []
                for i, rd in enumerate(readers):
                    item = rd.next()
                    if item is not None:
                        heapq.heappush(heap, (item[0], item[1], i, item[2]))
                while heap:
                    _ts, _seq, i, row = heapq.heappop(heap)
                    yield row[1:] if final else row  # 结果里去掉内部序号列
                    rows += 1
                    with self.lock:
                        self.rows_out += 1
                    item = readers[i].next()
                    if item is not None:
                        heapq.heappush(heap, (item[0], item[1], i, item[2]))

            entry = _write_checked(self, out_path, head, row_iter())
        finally:
            for rd in readers:
                rd.close(delete=False)
        with self.lock:
            self.merge_pass += 1
            if not final:
                self.run_seq += 1
        entry["rows"] = rows
        return entry


def _write_checked(job, path, header_row, rows):
    """把表头与数据行写入 path，按 FLUSH_BYTES 分批核算工作文件空间。

    每批写入前先登记 reserved（空间不足时在此暂停），整批落盘后再转为
    used；写文件本身不持有 SortJob.lock，暂停/查询/调额不会被写入阻塞。
    返回 {"path", "bytes"}。
    """
    sio = io.StringIO()
    writer = csv.writer(sio, lineterminator="\n")
    chunks = []
    pending = 0
    written = 0

    def encode(row):
        sio.seek(0)
        sio.truncate(0)
        writer.writerow(row)
        return sio.getvalue().encode("utf-8")

    def flush():
        nonlocal pending, written
        if not chunks:
            return
        size = pending
        job.wait_for_space(size)          # 登记 reserved，必要时暂停
        try:
            with open(path, "ab" if written else "wb") as f:
                for data in chunks:
                    f.write(data)
        except BaseException:
            job.release_reserved(size)
            raise
        job.commit_reserved(size)         # reserved -> used
        written += size
        pending = 0
        chunks.clear()

    if header_row is not None:
        data = encode(header_row)
        chunks.append(data)
        pending += len(data)
    for row in rows:
        data = encode(row)
        chunks.append(data)
        pending += len(data)
        if pending >= FLUSH_BYTES:
            flush()
    flush()
    return {"path": path, "bytes": written}


def _chain_first(first, reader):
    yield first
    yield from reader
