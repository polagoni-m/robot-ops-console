#include <gtest/gtest.h>

#include <cstdio>
#include <fstream>
#include <stdexcept>

#include "kitti.hpp"

namespace {
std::string tmpPath(const char* name) { return std::string(::testing::TempDir()) + name; }
}  // namespace

TEST(KittiLoader, ReadsXyzi) {
  const float data[] = {1.f, 2.f, 3.f, 0.5f, -4.f, 5.f, -6.f, 0.25f};
  const auto path = tmpPath("scan.bin");
  std::ofstream(path, std::ios::binary).write(reinterpret_cast<const char*>(data), sizeof(data));
  const auto pts = roc::loadKittiBin(path);
  ASSERT_EQ(pts.size(), 2u);
  EXPECT_FLOAT_EQ(pts[1].x, -4.f);
  EXPECT_FLOAT_EQ(pts[1].z, -6.f);
  EXPECT_FLOAT_EQ(pts[0].intensity, 0.5f);
  const auto b = roc::computeBounds(pts);
  EXPECT_FLOAT_EQ(b.minZ, -6.f);
  EXPECT_FLOAT_EQ(b.maxZ, 3.f);
}

TEST(KittiLoader, RejectsTruncatedFile) {
  const auto path = tmpPath("bad.bin");
  std::ofstream(path, std::ios::binary).write("12345", 5);
  EXPECT_THROW(roc::loadKittiBin(path), std::runtime_error);
  EXPECT_THROW(roc::loadKittiBin(tmpPath("missing.bin")), std::runtime_error);
}

TEST(KittiLoader, ParsesBoxesJson) {
  const auto path = tmpPath("boxes.json");
  std::ofstream(path) << R"([{"label":"Car","center":[1,2,3],"size":[4,1.8,1.5],"yaw":0.5}])";
  const auto boxes = roc::loadBoxesJson(path);
  ASSERT_EQ(boxes.size(), 1u);
  EXPECT_EQ(boxes[0].label, "Car");
  EXPECT_FLOAT_EQ(boxes[0].size.x, 4.f);
  EXPECT_FLOAT_EQ(boxes[0].yaw, 0.5f);
}

TEST(KittiLoader, RejectsMalformedBoxes) {
  const auto path = tmpPath("badboxes.json");
  std::ofstream(path) << R"([{"label":"Car","center":[1,2],"size":[4,1.8,1.5],"yaw":0}])";
  EXPECT_THROW(roc::loadBoxesJson(path), std::runtime_error);
  std::ofstream(path) << "not json";
  EXPECT_THROW(roc::loadBoxesJson(path), std::runtime_error);
}

TEST(KittiLoader, LoadsCommittedSampleIfPresent) {
  const char* p = "../../data/kitti/sample/drive0009_0000.bin";
  if (!std::ifstream(p)) GTEST_SKIP() << "sample not found relative to build dir";
  const auto pts = roc::loadKittiBin(p);
  EXPECT_GT(pts.size(), 100000u);
}
