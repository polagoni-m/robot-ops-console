#pragma once
#include <array>

#include "geometry.hpp"

namespace roc {

/// Column-major 4x4 matrix (OpenGL convention): m[col * 4 + row].
struct Mat4 {
  std::array<float, 16> m{};
  static Mat4 identity();
  float& at(int row, int col) { return m[col * 4 + row]; }
  float at(int row, int col) const { return m[col * 4 + row]; }
  Mat4 operator*(const Mat4& o) const;
  /// Transform a point (w = 1) with perspective divide.
  Vec3 transformPoint(const Vec3& p) const;
};

Mat4 lookAt(const Vec3& eye, const Vec3& target, const Vec3& up);
Mat4 perspective(float fovYRad, float aspect, float zNear, float zFar);

/// Orbit camera around a target, z-up (sensor frame).
struct OrbitCamera {
  Vec3 target{10.f, 0.f, 0.f};
  float distance = 40.f;
  float yaw = -2.6f;   // azimuth (rad), measured from +x toward +y
  float pitch = 0.5f;  // elevation (rad)
  float fovY = 1.0472f;
  float zNear = 0.1f, zFar = 500.f;

  Vec3 eye() const;
  void orbit(float dYaw, float dPitch);  // pitch clamped to (-89, 89) deg
  void zoom(float factor);              // distance *= factor, clamped to [1, 400]
  Mat4 view() const;
  Mat4 projection(float aspect) const;
};

}  // namespace roc
