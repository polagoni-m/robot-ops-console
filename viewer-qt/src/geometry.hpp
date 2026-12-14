#pragma once
#include <array>
#include <string>
#include <vector>

namespace roc {

struct Vec3 {
  float x = 0, y = 0, z = 0;
};

struct Box3D {
  std::string label;
  Vec3 center;  // box centre, sensor frame (m)
  Vec3 size;    // length (x), width (y), height (z)
  float yaw = 0;  // about +z (rad)
};

/// 8 corners: bottom face counter-clockwise, then top face in the same order.
std::array<Vec3, 8> boxCorners(const Box3D& b);

/// The 12 edges as index pairs into boxCorners().
const std::array<std::array<int, 2>, 12>& boxEdges();

/// Line-list vertices (12 edges * 2 vertices * xyz) for all boxes, ready for GL_LINES.
std::vector<float> boxLineVertices(const std::vector<Box3D>& boxes);

}  // namespace roc
