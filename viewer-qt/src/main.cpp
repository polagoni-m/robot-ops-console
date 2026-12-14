// roc_pc_viewer: interactive KITTI point-cloud viewer, plus a headless benchmark mode.
//   roc_pc_viewer --frame scan.bin [--boxes boxes.json]
//   roc_pc_viewer --frame scan.bin --boxes b.json --bench 600 --out bench.json [--png shot.png]
#include <QApplication>
#include <QCommandLineParser>
#include <QElapsedTimer>
#include <QFile>
#include <QJsonArray>
#include <QJsonDocument>
#include <QJsonObject>
#include <QOffscreenSurface>
#include <QOpenGLContext>
#include <QOpenGLFramebufferObject>
#include <QSurfaceFormat>
#include <algorithm>
#include <cmath>
#include <iostream>

#include "renderer.hpp"
#include "viewer_widget.hpp"

using namespace roc;

static int runBench(const std::vector<Point>& pts, const std::vector<Box3D>& boxes, int frames, int w, int h,
                    float pointSize, const QString& out, const QString& png) {
  QOffscreenSurface surface;
  surface.setFormat(QSurfaceFormat::defaultFormat());
  surface.create();
  QOpenGLContext ctx;
  ctx.setFormat(QSurfaceFormat::defaultFormat());
  if (!ctx.create() || !ctx.makeCurrent(&surface)) {
    std::cerr << "failed to create an OpenGL context\n";
    return 2;
  }
  auto* f = ctx.extraFunctions();
  const QString glRenderer = reinterpret_cast<const char*>(f->glGetString(GL_RENDERER));
  const QString glVersion = reinterpret_cast<const char*>(f->glGetString(GL_VERSION));
  const QString glVendor = reinterpret_cast<const char*>(f->glGetString(GL_VENDOR));
  QOpenGLFramebufferObjectFormat fmt;
  fmt.setAttachment(QOpenGLFramebufferObject::Depth);
  QOpenGLFramebufferObject fbo(w, h, fmt);
  fbo.bind();

  PointCloudRenderer r;
  r.initialize();
  r.setCloud(pts, boxes);
  r.pointSize = pointSize;
  OrbitCamera cam;

  // warm-up
  for (int i = 0; i < 10; ++i) r.render(cam, w, h);
  f->glFinish();

  std::vector<double> frameMs;
  frameMs.reserve(static_cast<std::size_t>(frames));
  QElapsedTimer total, t;
  total.start();
  for (int i = 0; i < frames; ++i) {
    t.start();
    cam.orbit(2.f * 3.14159265f / 240.f, 0.f);  // one revolution every 240 frames
    r.render(cam, w, h);
    f->glFinish();  // include GPU/rasterizer time in each frame
    frameMs.push_back(static_cast<double>(t.nsecsElapsed()) / 1e6);
  }
  const double totalS = static_cast<double>(total.nsecsElapsed()) / 1e9;
  if (!png.isEmpty()) fbo.toImage().save(png);

  std::vector<double> s = frameMs;
  std::sort(s.begin(), s.end());
  auto pct = [&](double p) { return s[std::min(s.size() - 1, static_cast<std::size_t>(std::ceil(p / 100.0 * s.size())) - 1)]; };
  QJsonObject o;
  o["frames"] = frames;
  o["width"] = w;
  o["height"] = h;
  o["points"] = r.pointCount();
  o["boxes"] = r.boxCount();
  o["point_size_px"] = static_cast<double>(pointSize);
  o["total_s"] = totalS;
  o["fps_mean"] = frames / totalS;
  o["frame_ms_p50"] = pct(50);
  o["frame_ms_p95"] = pct(95);
  o["frame_ms_p99"] = pct(99);
  o["gl_renderer"] = glRenderer;
  o["gl_version"] = glVersion;
  o["gl_vendor"] = glVendor;
  o["qt_version"] = QString(qVersion());
  o["qpa_platform"] = QGuiApplication::platformName();
  o["method"] = "QOffscreenSurface + FBO, orbiting camera, glFinish() after every frame";
  const QByteArray json = QJsonDocument(o).toJson();
  std::cout << json.toStdString();
  if (!out.isEmpty()) {
    QFile file(out);
    if (file.open(QIODevice::WriteOnly)) file.write(json);
  }
  r.release();
  fbo.release();
  ctx.doneCurrent();
  return 0;
}

int main(int argc, char** argv) {
  QSurfaceFormat fmt;
  fmt.setVersion(3, 3);
  fmt.setProfile(QSurfaceFormat::CoreProfile);
  fmt.setDepthBufferSize(24);
  fmt.setSwapInterval(0);
  QSurfaceFormat::setDefaultFormat(fmt);
  QApplication app(argc, argv);
  QCommandLineParser p;
  p.addHelpOption();
  p.addOption({"frame", "KITTI velodyne .bin", "path"});
  p.addOption({"boxes", "boxes .json (scripts/prepare_kitti.py)", "path"});
  p.addOption({"bench", "headless benchmark: render N frames offscreen", "N"});
  p.addOption({"size", "benchmark framebuffer WxH", "WxH", "1280x720"});
  p.addOption({"point-size", "point size in px", "px", "2"});
  p.addOption({"out", "benchmark JSON output", "path"});
  p.addOption({"png", "save last benchmark frame", "path"});
  p.process(app);
  if (!p.isSet("frame")) {
    std::cerr << "--frame is required\n";
    return 1;
  }
  try {
    auto pts = loadKittiBin(p.value("frame").toStdString());
    std::vector<Box3D> boxes;
    if (p.isSet("boxes")) boxes = loadBoxesJson(p.value("boxes").toStdString());
    if (p.isSet("bench")) {
      const auto wh = p.value("size").split('x');
      return runBench(pts, boxes, p.value("bench").toInt(), wh.value(0).toInt(), wh.value(1).toInt(),
                      p.value("point-size").toFloat(), p.value("out"), p.value("png"));
    }
    ViewerWidget w(std::move(pts), std::move(boxes));
    w.resize(1280, 720);
    w.show();
    return QApplication::exec();
  } catch (const std::exception& e) {
    std::cerr << "error: " << e.what() << "\n";
    return 1;
  }
}
