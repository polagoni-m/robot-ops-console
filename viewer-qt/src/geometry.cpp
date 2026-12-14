#include "geometry.hpp"

#include <cmath>

namespace roc {

std::array<Vec3, 8> boxCorners(const Box3D& b) {
  const float l = b.size.x / 2, w = b.size.y / 2, h = b.size.z / 2;
  const float c = std::cos(b.yaw), s = std::sin(b.yaw);
  const float local[4][2] = {{l, w}, {-l, w}, {-l, -w}, {l, -w}};
  std::array<Vec3, 8> out{};
  for (int k = 0; k < 2; ++k) {
    const float dz = k == 0 ? -h : h;
    for (int i = 0; i < 4; ++i) {
      const float x = local[i][0], y = local[i][1];
      out[k * 4 + i] = {b.center.x + c * x - s * y, b.center.y + s * x + c * y, b.center.z + dz};
    }
  }
  return out;
}

const std::array<std::array<int, 2>, 12>& boxEdges() {
  static const std::array<std::array<int, 2>, 12> e{{{0, 1}, {1, 2}, {2, 3}, {3, 0},
                                                     {4, 5}, {5, 6}, {6, 7}, {7, 4},
                                                     {0, 4}, {1, 5}, {2, 6}, {3, 7}}};
  return e;
}

std::vector<float> boxLineVertices(const std::vector<Box3D>& boxes) {
  std::vector<float> v;
  v.reserve(boxes.size() * 12 * 6);
  for (const auto& b : boxes) {
    const auto c = boxCorners(b);
    for (const auto& e : boxEdges()) {
      for (int k : e) {
        v.push_back(c[k].x);
        v.push_back(c[k].y);
        v.push_back(c[k].z);
      }
    }
  }
  return v;
}

}  // namespace roc
