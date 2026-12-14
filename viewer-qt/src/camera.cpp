#include "camera.hpp"

#include <algorithm>
#include <cmath>

namespace roc {

namespace {
Vec3 sub(Vec3 a, Vec3 b) { return {a.x - b.x, a.y - b.y, a.z - b.z}; }
Vec3 cross(Vec3 a, Vec3 b) { return {a.y * b.z - a.z * b.y, a.z * b.x - a.x * b.z, a.x * b.y - a.y * b.x}; }
float dot(Vec3 a, Vec3 b) { return a.x * b.x + a.y * b.y + a.z * b.z; }
Vec3 normalize(Vec3 a) {
  const float n = std::sqrt(dot(a, a));
  return n > 0 ? Vec3{a.x / n, a.y / n, a.z / n} : a;
}
}  // namespace

Mat4 Mat4::identity() {
  Mat4 r;
  for (int i = 0; i < 4; ++i) r.at(i, i) = 1.f;
  return r;
}

Mat4 Mat4::operator*(const Mat4& o) const {
  Mat4 r;
  for (int row = 0; row < 4; ++row)
    for (int col = 0; col < 4; ++col) {
      float s = 0;
      for (int k = 0; k < 4; ++k) s += at(row, k) * o.at(k, col);
      r.at(row, col) = s;
    }
  return r;
}

Vec3 Mat4::transformPoint(const Vec3& p) const {
  const float x = at(0, 0) * p.x + at(0, 1) * p.y + at(0, 2) * p.z + at(0, 3);
  const float y = at(1, 0) * p.x + at(1, 1) * p.y + at(1, 2) * p.z + at(1, 3);
  const float z = at(2, 0) * p.x + at(2, 1) * p.y + at(2, 2) * p.z + at(2, 3);
  const float w = at(3, 0) * p.x + at(3, 1) * p.y + at(3, 2) * p.z + at(3, 3);
  return {x / w, y / w, z / w};
}

Mat4 lookAt(const Vec3& eye, const Vec3& target, const Vec3& up) {
  const Vec3 f = normalize(sub(target, eye));
  const Vec3 s = normalize(cross(f, up));
  const Vec3 u = cross(s, f);
  Mat4 r = Mat4::identity();
  r.at(0, 0) = s.x; r.at(0, 1) = s.y; r.at(0, 2) = s.z;
  r.at(1, 0) = u.x; r.at(1, 1) = u.y; r.at(1, 2) = u.z;
  r.at(2, 0) = -f.x; r.at(2, 1) = -f.y; r.at(2, 2) = -f.z;
  r.at(0, 3) = -dot(s, eye);
  r.at(1, 3) = -dot(u, eye);
  r.at(2, 3) = dot(f, eye);
  return r;
}

Mat4 perspective(float fovYRad, float aspect, float zNear, float zFar) {
  const float t = 1.f / std::tan(fovYRad / 2.f);
  Mat4 r;
  r.at(0, 0) = t / aspect;
  r.at(1, 1) = t;
  r.at(2, 2) = (zFar + zNear) / (zNear - zFar);
  r.at(2, 3) = 2.f * zFar * zNear / (zNear - zFar);
  r.at(3, 2) = -1.f;
  return r;
}

Vec3 OrbitCamera::eye() const {
  const float cp = std::cos(pitch);
  return {target.x + distance * cp * std::cos(yaw), target.y + distance * cp * std::sin(yaw),
          target.z + distance * std::sin(pitch)};
}

void OrbitCamera::orbit(float dYaw, float dPitch) {
  yaw += dYaw;
  const float lim = 89.f * 3.14159265f / 180.f;
  pitch = std::clamp(pitch + dPitch, -lim, lim);
}

void OrbitCamera::zoom(float factor) { distance = std::clamp(distance * factor, 1.f, 400.f); }

Mat4 OrbitCamera::view() const { return lookAt(eye(), target, {0.f, 0.f, 1.f}); }

Mat4 OrbitCamera::projection(float aspect) const { return perspective(fovY, aspect, zNear, zFar); }

}  // namespace roc
