#include "renderer.hpp"

#include <stdexcept>

namespace roc {

static std::unique_ptr<QOpenGLShaderProgram> makeProgram(const char* vs, const char* fs) {
  auto p = std::make_unique<QOpenGLShaderProgram>();
  if (!p->addShaderFromSourceFile(QOpenGLShader::Vertex, vs) ||
      !p->addShaderFromSourceFile(QOpenGLShader::Fragment, fs) || !p->link())
    throw std::runtime_error("shader build failed: " + p->log().toStdString());
  return p;
}

void PointCloudRenderer::initialize() {
  initializeOpenGLFunctions();
  pointProg_ = makeProgram(":/shaders/points.vert", ":/shaders/points.frag");
  lineProg_ = makeProgram(":/shaders/lines.vert", ":/shaders/lines.frag");
  pointVao_.create();
  lineVao_.create();
  pointVbo_.create();
  lineVbo_.create();
  glEnable(GL_DEPTH_TEST);
  glEnable(GL_PROGRAM_POINT_SIZE);
}

void PointCloudRenderer::setCloud(const std::vector<Point>& pts, const std::vector<Box3D>& boxes) {
  bounds_ = computeBounds(pts);
  nPoints_ = static_cast<int>(pts.size());
  pointVao_.bind();
  pointVbo_.bind();
  pointVbo_.allocate(pts.data(), static_cast<int>(pts.size() * sizeof(Point)));
  glEnableVertexAttribArray(0);
  glVertexAttribPointer(0, 3, GL_FLOAT, GL_FALSE, sizeof(Point), nullptr);
  glEnableVertexAttribArray(1);
  glVertexAttribPointer(1, 1, GL_FLOAT, GL_FALSE, sizeof(Point), reinterpret_cast<void*>(3 * sizeof(float)));
  pointVao_.release();

  const auto lines = boxLineVertices(boxes);
  nBoxVerts_ = static_cast<int>(lines.size() / 3);
  lineVao_.bind();
  lineVbo_.bind();
  lineVbo_.allocate(lines.data(), static_cast<int>(lines.size() * sizeof(float)));
  glEnableVertexAttribArray(0);
  glVertexAttribPointer(0, 3, GL_FLOAT, GL_FALSE, 3 * sizeof(float), nullptr);
  lineVao_.release();
}

void PointCloudRenderer::render(const OrbitCamera& cam, int width, int height) {
  glViewport(0, 0, width, height);
  glClearColor(0.043f, 0.055f, 0.078f, 1.f);
  glClear(GL_COLOR_BUFFER_BIT | GL_DEPTH_BUFFER_BIT);
  const Mat4 mvp = cam.projection(static_cast<float>(width) / static_cast<float>(height)) * cam.view();

  pointProg_->bind();
  glUniformMatrix4fv(pointProg_->uniformLocation("uMvp"), 1, GL_FALSE, mvp.m.data());
  pointProg_->setUniformValue("uPointSize", pointSize);
  pointProg_->setUniformValue("uColorMode", colorMode);
  pointProg_->setUniformValue("uRoundPoints", roundPoints ? 1 : 0);
  if (colorMode == 0)
    pointProg_->setUniformValue("uRange", QVector2D(-2.0f, 1.5f));  // metres in sensor frame
  else
    pointProg_->setUniformValue("uRange", QVector2D(bounds_.minI, bounds_.maxI));
  pointVao_.bind();
  glDrawArrays(GL_POINTS, 0, nPoints_);
  pointVao_.release();

  lineProg_->bind();
  glUniformMatrix4fv(lineProg_->uniformLocation("uMvp"), 1, GL_FALSE, mvp.m.data());
  lineProg_->setUniformValue("uColor", QVector3D(1.0f, 0.92f, 0.23f));
  lineVao_.bind();
  glDrawArrays(GL_LINES, 0, nBoxVerts_);
  lineVao_.release();
}

void PointCloudRenderer::release() {
  pointVbo_.destroy();
  lineVbo_.destroy();
  pointVao_.destroy();
  lineVao_.destroy();
  pointProg_.reset();
  lineProg_.reset();
}

}  // namespace roc
