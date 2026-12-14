#pragma once
#include <QOpenGLBuffer>
#include <QOpenGLExtraFunctions>
#include <QOpenGLShaderProgram>
#include <QOpenGLVertexArrayObject>
#include <memory>
#include <vector>

#include "camera.hpp"
#include "kitti.hpp"

namespace roc {

/// GL 3.3 core renderer for one point cloud + its boxes. Needs a current context.
class PointCloudRenderer : protected QOpenGLExtraFunctions {
 public:
  void initialize();
  void setCloud(const std::vector<Point>& pts, const std::vector<Box3D>& boxes);
  void render(const OrbitCamera& cam, int width, int height);
  void release();

  float pointSize = 2.0f;
  int colorMode = 0;  // 0 height, 1 intensity
  bool roundPoints = true;
  int pointCount() const { return nPoints_; }
  int boxCount() const { return nBoxVerts_ / 24; }

 private:
  std::unique_ptr<QOpenGLShaderProgram> pointProg_, lineProg_;
  QOpenGLVertexArrayObject pointVao_, lineVao_;
  QOpenGLBuffer pointVbo_{QOpenGLBuffer::VertexBuffer}, lineVbo_{QOpenGLBuffer::VertexBuffer};
  int nPoints_ = 0, nBoxVerts_ = 0;
  Bounds bounds_;
};

}  // namespace roc
