#include <gtest/gtest.h>

#include <cmath>

#include "camera.hpp"

TEST(CameraMath, IdentityMultiply) {
  const auto i = roc::Mat4::identity();
  auto m = roc::perspective(1.0f, 1.5f, 0.1f, 100.f);
  const auto r = i * m;
  for (int k = 0; k < 16; ++k) EXPECT_FLOAT_EQ(r.m[k], m.m[k]);
}

TEST(CameraMath, LookAtPutsTargetOnNegativeZ) {
  const auto v = roc::lookAt({0, 0, 10}, {0, 0, 0}, {0, 1, 0});
  const auto p = v.transformPoint({0, 0, 0});
  EXPECT_NEAR(p.x, 0, 1e-6);
  EXPECT_NEAR(p.y, 0, 1e-6);
  EXPECT_NEAR(p.z, -10, 1e-5);
}

TEST(CameraMath, PerspectiveMapsNearAndFarToNdc) {
  const auto P = roc::perspective(1.0f, 1.0f, 1.f, 100.f);
  EXPECT_NEAR(P.transformPoint({0, 0, -1}).z, -1.f, 1e-5);
  EXPECT_NEAR(P.transformPoint({0, 0, -100}).z, 1.f, 1e-4);
}

TEST(CameraMath, OrbitTargetProjectsToCentre) {
  roc::OrbitCamera cam;
  cam.target = {10, 2, 0};
  for (float yaw : {0.f, 1.f, 2.5f}) {
    cam.yaw = yaw;
    const auto mvp = cam.projection(16.f / 9.f) * cam.view();
    const auto ndc = mvp.transformPoint(cam.target);
    EXPECT_NEAR(ndc.x, 0, 1e-5);
    EXPECT_NEAR(ndc.y, 0, 1e-5);
    EXPECT_GT(ndc.z, -1);
    EXPECT_LT(ndc.z, 1);
  }
}

TEST(CameraMath, EyeDistanceAndClamps) {
  roc::OrbitCamera cam;
  cam.distance = 25;
  const auto e = cam.eye();
  const float d = std::sqrt((e.x - cam.target.x) * (e.x - cam.target.x) + (e.y - cam.target.y) * (e.y - cam.target.y) +
                            (e.z - cam.target.z) * (e.z - cam.target.z));
  EXPECT_NEAR(d, 25, 1e-4);
  cam.orbit(0, 10);
  EXPECT_LT(cam.pitch, 1.5708f);
  cam.zoom(1e6f);
  EXPECT_FLOAT_EQ(cam.distance, 400.f);
  cam.zoom(1e-9f);
  EXPECT_FLOAT_EQ(cam.distance, 1.f);
}
