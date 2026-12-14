#pragma once
#include <QElapsedTimer>
#include <QOpenGLWidget>
#include <QPoint>

#include "renderer.hpp"

namespace roc {

class ViewerWidget : public QOpenGLWidget {
  Q_OBJECT
 public:
  ViewerWidget(std::vector<Point> pts, std::vector<Box3D> boxes, QWidget* parent = nullptr);
  ~ViewerWidget() override;

 protected:
  void initializeGL() override;
  void paintGL() override;
  void mousePressEvent(QMouseEvent* e) override;
  void mouseMoveEvent(QMouseEvent* e) override;
  void wheelEvent(QWheelEvent* e) override;
  void keyPressEvent(QKeyEvent* e) override;

 private:
  std::vector<Point> pts_;
  std::vector<Box3D> boxes_;
  PointCloudRenderer r_;
  OrbitCamera cam_;
  QPoint last_;
  QElapsedTimer fpsTimer_;
  int frames_ = 0;
};

}  // namespace roc
