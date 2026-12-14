#include <gtest/gtest.h>

#include <algorithm>
#include <cmath>

#include "geometry.hpp"

TEST(BoxGeometry, AxisAlignedCorners) {
  roc::Box3D b{"Car", {10, 0, 1}, {4, 2, 1.5f}, 0};
  const auto c = roc::boxCorners(b);
  EXPECT_FLOAT_EQ(c[0].x, 12.f);
  EXPECT_FLOAT_EQ(c[0].y, 1.f);
  EXPECT_FLOAT_EQ(c[0].z, 0.25f);
  EXPECT_FLOAT_EQ(c[6].x, 8.f);
  EXPECT_FLOAT_EQ(c[6].y, -1.f);
  EXPECT_FLOAT_EQ(c[6].z, 1.75f);
}

TEST(BoxGeometry, YawRotatesLengthOntoY) {
  roc::Box3D b{"Car", {0, 0, 0}, {4, 2, 1}, static_cast<float>(M_PI / 2)};
  const auto c = roc::boxCorners(b);
  float minY = 1e9f, maxY = -1e9f, minX = 1e9f, maxX = -1e9f;
  for (const auto& p : c) {
    minY = std::min(minY, p.y);
    maxY = std::max(maxY, p.y);
    minX = std::min(minX, p.x);
    maxX = std::max(maxX, p.x);
  }
  EXPECT_NEAR(maxY - minY, 4.f, 1e-5);
  EXPECT_NEAR(maxX - minX, 2.f, 1e-5);
}

TEST(BoxGeometry, EdgesAreTwelveAndHaveBoxLengths) {
  roc::Box3D b{"x", {0, 0, 0}, {3, 2, 1}, 0.3f};
  const auto c = roc::boxCorners(b);
  int len3 = 0, len2 = 0, len1 = 0;
  for (const auto& e : roc::boxEdges()) {
    const auto& a = c[e[0]];
    const auto& z = c[e[1]];
    const float d = std::sqrt((a.x - z.x) * (a.x - z.x) + (a.y - z.y) * (a.y - z.y) + (a.z - z.z) * (a.z - z.z));
    if (std::fabs(d - 3) < 1e-5) ++len3;
    if (std::fabs(d - 2) < 1e-5) ++len2;
    if (std::fabs(d - 1) < 1e-5) ++len1;
  }
  EXPECT_EQ(len3, 4);
  EXPECT_EQ(len2, 4);
  EXPECT_EQ(len1, 4);
}

TEST(BoxGeometry, LineVerticesLayout) {
  std::vector<roc::Box3D> boxes(3, roc::Box3D{"x", {0, 0, 0}, {1, 1, 1}, 0});
  EXPECT_EQ(roc::boxLineVertices(boxes).size(), 3u * 12 * 2 * 3);
  EXPECT_TRUE(roc::boxLineVertices({}).empty());
}
