#include "kitti.hpp"

#include <QFile>
#include <QJsonArray>
#include <QJsonDocument>
#include <QJsonObject>
#include <algorithm>
#include <fstream>
#include <stdexcept>

namespace roc {

std::vector<Point> loadKittiBin(const std::string& path) {
  std::ifstream f(path, std::ios::binary | std::ios::ate);
  if (!f) throw std::runtime_error("cannot open " + path);
  const auto size = static_cast<std::size_t>(f.tellg());
  if (size % sizeof(Point) != 0) throw std::runtime_error("size is not a multiple of 16 bytes: " + path);
  std::vector<Point> pts(size / sizeof(Point));
  f.seekg(0);
  f.read(reinterpret_cast<char*>(pts.data()), static_cast<std::streamsize>(size));
  if (!f) throw std::runtime_error("short read: " + path);
  return pts;
}

std::vector<Box3D> loadBoxesJson(const std::string& path) {
  QFile f(QString::fromStdString(path));
  if (!f.open(QIODevice::ReadOnly)) throw std::runtime_error("cannot open " + path);
  QJsonParseError err{};
  const auto doc = QJsonDocument::fromJson(f.readAll(), &err);
  if (err.error != QJsonParseError::NoError || !doc.isArray())
    throw std::runtime_error("invalid boxes json: " + path);
  std::vector<Box3D> out;
  for (const auto& v : doc.array()) {
    const auto o = v.toObject();
    const auto c = o["center"].toArray();
    const auto s = o["size"].toArray();
    if (c.size() != 3 || s.size() != 3) throw std::runtime_error("box needs center[3] and size[3]");
    Box3D b;
    b.label = o["label"].toString().toStdString();
    b.center = {static_cast<float>(c[0].toDouble()), static_cast<float>(c[1].toDouble()),
                static_cast<float>(c[2].toDouble())};
    b.size = {static_cast<float>(s[0].toDouble()), static_cast<float>(s[1].toDouble()),
              static_cast<float>(s[2].toDouble())};
    b.yaw = static_cast<float>(o["yaw"].toDouble());
    out.push_back(b);
  }
  return out;
}

Bounds computeBounds(const std::vector<Point>& pts) {
  Bounds b;
  if (pts.empty()) return b;
  b.minZ = b.maxZ = pts[0].z;
  b.minI = b.maxI = pts[0].intensity;
  for (const auto& p : pts) {
    b.minZ = std::min(b.minZ, p.z);
    b.maxZ = std::max(b.maxZ, p.z);
    b.minI = std::min(b.minI, p.intensity);
    b.maxI = std::max(b.maxI, p.intensity);
  }
  return b;
}

}  // namespace roc
