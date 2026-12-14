#pragma once
#include <string>
#include <vector>

#include "geometry.hpp"

namespace roc {

struct Point {
  float x, y, z, intensity;
};

/// KITTI velodyne scan: float32 [x, y, z, reflectance] per point. Throws std::runtime_error.
std::vector<Point> loadKittiBin(const std::string& path);

/// Boxes JSON written by scripts/prepare_kitti.py: [{label, center[3], size[3], yaw}, ...].
std::vector<Box3D> loadBoxesJson(const std::string& path);

struct Bounds {
  float minZ = 0.f, maxZ = 0.f;
  float minI = 0.f, maxI = 0.f;
};
Bounds computeBounds(const std::vector<Point>& pts);

}  // namespace roc
