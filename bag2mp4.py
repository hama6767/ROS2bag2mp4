#!/usr/bin/env python3
"""
ROS2 bag (Image / CompressedImage) → MP4 converter with a simple Tkinter GUI.
- Drag & drop a bag *directory* (or use the Browse button)
- Click "Scan bag" to list image topics
- Choose topic, set FPS, and convert
Requirements at runtime (in PATH / ROS2 env sourced):
  - ros2 (ros2 bag / ros2 run image_view image_saver / image_transport)
  - ffmpeg
Notes:
  - This script uses image_view's image_saver to dump frames, then encodes to MP4.
  - For CompressedImage topics, it auto-starts image_transport republish (compressed → raw).
  - Timing is fixed-FPS output (simple & robust). For exact ROS timestamps (VFR), consider a custom rosbag2_py script.
"""

import os
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from dataclasses import dataclass

from PySide6 import QtCore, QtGui, QtWidgets

APP_TITLE = "ROS2 Bag → MP4 (PySide6)"
DEFAULT_FPS = 30
PNG_PATTERN = "frame%06d.png"

# ---------------------------- Helpers ----------------------------

def which(cmd: str) -> bool:
    return shutil.which(cmd) is not None

def run_cmd(cmd, cwd=None, env=None, stream_cb=None):
    """Run a command and stream lines to callback."""
    if isinstance(cmd, str):
        cmd_list = shlex.split(cmd)
    else:
        cmd_list = cmd
    proc = subprocess.Popen(
        cmd_list,
        cwd=cwd,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
        universal_newlines=True,
    )
    out_lines = []
    try:
        for line in proc.stdout:
            out_lines.append(line)
            if stream_cb:
                stream_cb(line.rstrip("\n"))
        proc.wait()
    finally:
        try:
            proc.stdout.close()
        except Exception:
            pass
    return proc.returncode, "".join(out_lines)

def parse_ros2_bag_info(text: str):
    topics = []
    # Pattern 1: "Topic: /xxx | Type: sensor_msgs/msg/Image | ..."
    topic_type_pairs = re.findall(r"Topic:\s*(\S+)\s*\|\s*Type:\s*([^\|\n\r]+)", text)
    if topic_type_pairs:
        for t, ty in topic_type_pairs:
            topics.append((t.strip(), ty.strip()))
    else:
        # YAML-like fallback
        current_topic = None
        current_type = None
        for line in text.splitlines():
            m1 = re.search(r"^\s*(Topic|topic):\s*(\S+)", line)
            m2 = re.search(r"^\s*(Type|type):\s*([A-Za-z0-9_\/]+)", line)
            if m1:
                current_topic = m1.group(2).strip()
            if m2:
                current_type = m2.group(2).strip()
            if current_topic and current_type:
                topics.append((current_topic, current_type))
                current_topic, current_type = None, None
    return topics

def build_embedded_subscriber_script(topic, msg_type, out_dir, reliability):
    """Return Python code that subscribes and saves PNG frames via cv_bridge."""
    return f"""\
import os, sys, time
from pathlib import Path
import rclpy
from rclpy.node import Node
from rclpy.qos import QoSProfile, ReliabilityPolicy, DurabilityPolicy, HistoryPolicy
from sensor_msgs.msg import Image, CompressedImage
from cv_bridge import CvBridge
import cv2

OUT = Path({out_dir!r}); OUT.mkdir(parents=True, exist_ok=True)
TOPIC = {topic!r}
MSGTYPE = {msg_type!r}
RELIAB = {reliability!r}

class Saver(Node):
    def __init__(self):
        super().__init__('bag_image_saver')
        q = QoSProfile(
            reliability=ReliabilityPolicy.BEST_EFFORT if RELIAB=='best_effort' else ReliabilityPolicy.RELIABLE,
            durability=DurabilityPolicy.VOLATILE,
            history=HistoryPolicy.KEEP_LAST,
            depth=10,
        )
        self.bridge = CvBridge()
        self.count = 0
        if MSGTYPE.endswith('CompressedImage'):
            self.sub = self.create_subscription(CompressedImage, TOPIC, self.cb_compressed, q)
        else:
            self.sub = self.create_subscription(Image, TOPIC, self.cb_image, q)

    def _save(self, img):
        self.count += 1
        fn = OUT / f"frame{{self.count:06d}}.png"
        cv2.imwrite(str(fn), img)

    def cb_image(self, msg: Image):
        try:
            img = self.bridge.imgmsg_to_cv2(msg, desired_encoding='passthrough')
            if img is None: return
            self._save(img)
        except Exception as e:
            self.get_logger().warn(f"imgmsg_to_cv2 failed: {{e}}")

    def cb_compressed(self, msg: CompressedImage):
        try:
            img = self.bridge.compressed_imgmsg_to_cv2(msg)
            if img is None: return
            self._save(img)
        except Exception as e:
            self.get_logger().warn(f"compressed_imgmsg_to_cv2 failed: {{e}}")

def main():
    rclpy.init(args=None)
    node = Saver()
    try:
        rclpy.spin(node)
    except KeyboardInterrupt:
        pass
    finally:
        node.destroy_node()
        rclpy.shutdown()

if __name__ == '__main__':
    main()
"""

# ---------------------------- Worker ----------------------------

class ConvertWorker(QtCore.QThread):
    logLine = QtCore.Signal(str)
    finishedOK = QtCore.Signal(str)
    finishedErr = QtCore.Signal(str)

    def __init__(self, bag_dir: str, topic: str, msg_type: str, fps: int, rate: float, out_mp4: str, reliability: str, parent=None):
        super().__init__(parent)
        self.bag_dir = bag_dir
        self.topic = topic
        self.msg_type = msg_type
        self.fps = fps
        self.rate = rate
        self.out_mp4 = out_mp4
        self.reliability = reliability

    def run(self):
        try:
            frames_dir = Path(tempfile.mkdtemp(prefix="ros2_frames_"))
            self.logLine.emit(f"作業ディレクトリ: {frames_dir}")

            # Start subscriber child process
            sub_code = build_embedded_subscriber_script(self.topic, self.msg_type, str(frames_dir), self.reliability)
            tmp_py = Path(tempfile.mkdtemp(prefix="ros2_sub_")) / "saver.py"
            tmp_py.write_text(sub_code, encoding="utf-8")
            sub_cmd = [sys.executable, str(tmp_py)]
            self.logLine.emit("$ " + " ".join(map(shlex.quote, sub_cmd)))
            sub_proc = subprocess.Popen(sub_cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
            time.sleep(1.5)

            # Play bag
            play_cmd = ["ros2", "bag", "play", self.bag_dir, "-r", str(self.rate)]
            self.logLine.emit("$ " + " ".join(map(shlex.quote, play_cmd)))
            code, _ = run_cmd(play_cmd, stream_cb=lambda s: self.logLine.emit(s))
            self.logLine.emit(f"bag再生が終了 (code={code})。フラッシュ待機中…")
            time.sleep(1.5)

            # Stop subscriber
            try:
                if sub_proc and sub_proc.poll() is None:
                    sub_proc.terminate()
                    try:
                        sub_proc.wait(timeout=2.0)
                    except subprocess.TimeoutExpired:
                        sub_proc.kill()
            except Exception:
                pass

            if not any(frames_dir.glob("frame*.png")):
                self.logLine.emit("フレームが生成されませんでした。トピック名/エンコーディング/QoSを確認してください。")
                raise RuntimeError("no frames")

            # Encode
            frame_glob = str(frames_dir / "frame%06d.png")
            ff_cmd = ["ffmpeg", "-y", "-framerate", str(self.fps), "-i", frame_glob, "-c:v", "libx264", "-pix_fmt", "yuv420p", self.out_mp4]
            self.logLine.emit("$ " + " ".join(map(shlex.quote, ff_cmd)))
            code, _ = run_cmd(ff_cmd, stream_cb=lambda s: self.logLine.emit(s))
            if code != 0:
                raise RuntimeError("ffmpeg encode failed")

            self.finishedOK.emit(self.out_mp4)
        except Exception as e:
            self.finishedErr.emit(str(e))


# ---------------------------- UI ----------------------------

class DropLineEdit(QtWidgets.QLineEdit):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.setAcceptDrops(True)

    def dragEnterEvent(self, e: QtGui.QDragEnterEvent):
        if e.mimeData().hasUrls():
            e.acceptProposedAction()
        else:
            super().dragEnterEvent(e)

    def dropEvent(self, e: QtGui.QDropEvent):
        for url in e.mimeData().urls():
            p = url.toLocalFile()
            if p:
                self.setText(p)
                break

@dataclass
class BagInfo:
    topics: list
    topic_type_map: dict

class MainWindow(QtWidgets.QMainWindow):
    def __init__(self):
        super().__init__()
        self.setWindowTitle(APP_TITLE)
        self.resize(980, 680)

        self.topic_type_map = {}

        central = QtWidgets.QWidget()
        self.setCentralWidget(central)
        lay = QtWidgets.QVBoxLayout(central)
        lay.setContentsMargins(16, 16, 16, 16)
        lay.setSpacing(12)

        # Top: bag path row
        pathRow = QtWidgets.QHBoxLayout()
        lay.addLayout(pathRow)
        lbl = QtWidgets.QLabel("Bagディレクトリ:")
        self.edBag = DropLineEdit()
        self.btnBrowse = QtWidgets.QPushButton("参照…")
        pathRow.addWidget(lbl); pathRow.addWidget(self.edBag, 1); pathRow.addWidget(self.btnBrowse)
        self.btnBrowse.clicked.connect(self.onBrowse)
        # Scan button
        self.btnScan = QtWidgets.QPushButton("bagをスキャン（トピック取得）")
        lay.addWidget(self.btnScan, 0, QtCore.Qt.AlignLeft)
        self.btnScan.clicked.connect(self.scanBag)

        # Topic row
        topicRow = QtWidgets.QHBoxLayout()
        lay.addLayout(topicRow)
        topicRow.addWidget(QtWidgets.QLabel("画像トピック:"))
        self.cmbTopic = QtWidgets.QComboBox()
        self.cmbTopic.setMinimumWidth(480)
        topicRow.addWidget(self.cmbTopic, 1)
        topicRow.addWidget(QtWidgets.QLabel("(Image / CompressedImageのみ)"))

        # Output row
        outRow = QtWidgets.QHBoxLayout()
        lay.addLayout(outRow)
        outRow.addWidget(QtWidgets.QLabel("出力MP4:"))
        self.edOut = QtWidgets.QLineEdit()
        self.btnOut = QtWidgets.QPushButton("保存先…")
        outRow.addWidget(self.edOut, 1); outRow.addWidget(self.btnOut)
        self.btnOut.clicked.connect(self.chooseOut)

        # Options row
        optRow = QtWidgets.QHBoxLayout()
        lay.addLayout(optRow)
        optRow.addWidget(QtWidgets.QLabel("出力FPS:"))
        self.spinFPS = QtWidgets.QSpinBox(); self.spinFPS.setRange(1, 240); self.spinFPS.setValue(DEFAULT_FPS)
        optRow.addWidget(self.spinFPS)
        optRow.addSpacing(20)
        optRow.addWidget(QtWidgets.QLabel("bag再生倍率(-r):"))
        self.spinRate = QtWidgets.QDoubleSpinBox(); self.spinRate.setRange(0.1, 10.0); self.spinRate.setDecimals(1); self.spinRate.setSingleStep(0.1); self.spinRate.setValue(1.0)
        optRow.addWidget(self.spinRate)
        optRow.addSpacing(20)
        optRow.addWidget(QtWidgets.QLabel("購読信頼性:"))
        self.rbBest = QtWidgets.QRadioButton("best_effort（推奨）")
        self.rbRel = QtWidgets.QRadioButton("reliable")
        self.rbBest.setChecked(True)
        optRow.addWidget(self.rbBest); optRow.addWidget(self.rbRel); optRow.addStretch(1)

        # Start button
        self.btnStart = QtWidgets.QPushButton("変換開始")
        self.btnStart.setFixedHeight(40)
        lay.addWidget(self.btnStart)
        self.btnStart.clicked.connect(self.startConvert)

        # Log
        lay.addWidget(QtWidgets.QLabel("ログ:"))
        self.log = QtWidgets.QPlainTextEdit()
        self.log.setReadOnly(True)
        self.log.setMaximumBlockCount(5000)
        lay.addWidget(self.log, 1)

        # Status bar
        self.status = self.statusBar()
        self.status.showMessage("準備完了")

        # Style
        self.applyStyle()

        # Shortcuts
        QtGui.QShortcut(QtGui.QKeySequence("Ctrl+O"), self, activated=self.onBrowse)
        QtGui.QShortcut(QtGui.QKeySequence("Ctrl+S"), self, activated=self.chooseOut)

    # ---- UI helpers ----

    def applyStyle(self):
        QtWidgets.QApplication.setStyle("Fusion")
        pal = QtGui.QPalette()
        pal.setColor(QtGui.QPalette.Window, QtGui.QColor(33, 36, 43))
        pal.setColor(QtGui.QPalette.WindowText, QtGui.QColor(230, 230, 230))
        pal.setColor(QtGui.QPalette.Base, QtGui.QColor(24, 26, 31))
        pal.setColor(QtGui.QPalette.AlternateBase, QtGui.QColor(33, 36, 43))
        pal.setColor(QtGui.QPalette.ToolTipBase, QtGui.QColor(255, 255, 255))
        pal.setColor(QtGui.QPalette.ToolTipText, QtGui.QColor(0, 0, 0))
        pal.setColor(QtGui.QPalette.Text, QtGui.QColor(220, 220, 220))
        pal.setColor(QtGui.QPalette.Button, QtGui.QColor(45, 50, 60))
        pal.setColor(QtGui.QPalette.ButtonText, QtGui.QColor(235, 235, 235))
        pal.setColor(QtGui.QPalette.BrightText, QtGui.QColor(255, 0, 0))
        pal.setColor(QtGui.QPalette.Highlight, QtGui.QColor(64, 128, 255))
        pal.setColor(QtGui.QPalette.HighlightedText, QtGui.QColor(255, 255, 255))
        self.setPalette(pal)
        self.setStyleSheet("""
            QLineEdit, QPlainTextEdit, QComboBox, QSpinBox, QDoubleSpinBox {
                border: 1px solid #505763; border-radius: 6px; padding: 6px;
                background: #1e2127; color: #e6e6e6;
            }
            QPushButton {
                border: 1px solid #5783ff; border-radius: 6px; padding: 8px 14px;
                background: #3b5cff; color: white; font-weight: 600;
            }
            QPushButton:hover { background: #5672ff; }
            QPushButton:disabled { background: #3a3f4b; border-color: #3a3f4b; color: #8d93a1; }
            QLabel { color: #d6d6d6; }
            QStatusBar { color: #cfcfcf; }
        """)

    def appendLog(self, line: str):
        self.log.appendPlainText(line)
        self.log.verticalScrollBar().setValue(self.log.verticalScrollBar().maximum())

    def onBrowse(self):
        d = QtWidgets.QFileDialog.getExistingDirectory(self, "bagディレクトリを選択")
        if d:
            self.edBag.setText(d)

    def chooseOut(self):
        fn, _ = QtWidgets.QFileDialog.getSaveFileName(self, "出力MP4の保存先", filter="MP4 Video (*.mp4);;All Files (*)")
        if fn:
            if not fn.lower().endswith(".mp4"):
                fn += ".mp4"
            self.edOut.setText(fn)

    # ---- Logic ----

    def scanBag(self):
        bag_dir = self.edBag.text().strip().strip('"')
        if not bag_dir or not Path(bag_dir).is_dir():
            QtWidgets.QMessageBox.warning(self, "入力不足", "bagディレクトリを指定してください。")
            return
        if not which("ros2"):
            QtWidgets.QMessageBox.critical(self, "エラー", "ros2が見つかりません。ROS2の環境をsourceしてください。")
            return
        self.appendLog(f"$ ros2 bag info {bag_dir}")
        code, out = run_cmd(["ros2", "bag", "info", bag_dir], stream_cb=self.appendLog)
        if code != 0:
            QtWidgets.QMessageBox.critical(self, "エラー", "ros2 bag info に失敗しました。ログを確認してください。")
            return

        topics = parse_ros2_bag_info(out)
        image_topics = []
        self.topic_type_map.clear()
        for t, ty in topics:
            if ty.strip() in ("sensor_msgs/msg/Image", "sensor_msgs/msg/CompressedImage"):
                image_topics.append(t)
                self.topic_type_map[t] = ty.strip()

        self.cmbTopic.clear()
        if not image_topics:
            QtWidgets.QMessageBox.information(self, "結果", "Image/CompressedImageトピックが見つかりませんでした。")
            return

        self.cmbTopic.addItems(image_topics)
        self.appendLog("検出トピック: " + ", ".join(f"{t} [{self.topic_type_map[t]}]" for t in image_topics))

        if not self.edOut.text().strip():
            base = Path(bag_dir).name
            suggested = str(Path(bag_dir).parent / f"{base}.mp4")
            self.edOut.setText(suggested)

    def startConvert(self):
        bag_dir = self.edBag.text().strip().strip('"')
        topic = self.cmbTopic.currentText().strip()
        out_mp4 = self.edOut.text().strip()
        fps = int(self.spinFPS.value())
        rate = float(self.spinRate.value())
        reliability = "best_effort" if self.rbBest.isChecked() else "reliable"

        if not bag_dir or not Path(bag_dir).is_dir():
            QtWidgets.QMessageBox.warning(self, "入力不足", "bagディレクトリを正しく指定してください。"); return
        if not topic:
            QtWidgets.QMessageBox.warning(self, "入力不足", "画像トピックを選択してください。"); return
        if fps <= 0:
            QtWidgets.QMessageBox.warning(self, "入力エラー", "FPSは1以上にしてください。"); return
        if not out_mp4:
            QtWidgets.QMessageBox.warning(self, "入力不足", "出力MP4の保存先を指定してください。"); return
        if not which("ros2"):
            QtWidgets.QMessageBox.critical(self, "エラー", "ros2が見つかりません。ROS2の環境をsourceしてください。"); return
        if not which("ffmpeg"):
            QtWidgets.QMessageBox.critical(self, "エラー", "ffmpegが見つかりません。インストールしてください。"); return

        msg_type = self.topic_type_map.get(topic, "")
        self.btnStart.setEnabled(False)
        self.status.showMessage("変換実行中…")

        self.worker = ConvertWorker(bag_dir, topic, msg_type, fps, rate, out_mp4, reliability)
        self.worker.logLine.connect(self.appendLog)
        self.worker.finishedOK.connect(self.onFinishOK)
        self.worker.finishedErr.connect(self.onFinishErr)
        self.worker.finished.connect(lambda: self.btnStart.setEnabled(True))
        self.worker.start()

    def onFinishOK(self, out_mp4: str):
        self.status.showMessage(f"完了: {out_mp4}")
        QtWidgets.QMessageBox.information(self, "完了", f"出力しました:\n{out_mp4}")

    def onFinishErr(self, msg: str):
        self.status.showMessage("エラーが発生しました。ログを確認してください。")
        QtWidgets.QMessageBox.critical(self, "エラー", f"変換中にエラーが発生しました:\n{msg}")


def main():
    app = QtWidgets.QApplication(sys.argv)
    win = MainWindow()
    win.show()
    # High-DPI scaling
    QtCore.QCoreApplication.setAttribute(QtCore.Qt.AA_EnableHighDpiScaling, True)
    sys.exit(app.exec())

if __name__ == "__main__":
    main()
