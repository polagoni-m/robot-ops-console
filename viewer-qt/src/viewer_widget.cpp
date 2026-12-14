#include "viewer_widget.hpp"

#include <QKeyEvent>
#include <QMouseEvent>
#include <QWheelEvent>

namespace roc {

ViewerWidget::ViewerWidget(std::vector<Point> pts, std::vector<Box3D> boxes, QWidget* parent)
    : QOpenGLWidget(parent), pts_(std::move(pts)), boxes_(std::move(boxes)) {
  setFocusPolicy(Qt::StrongFocus);
}

ViewerWidget::~ViewerWidget() {
  makeCurrent();
  r_.release();
  doneCurrent();
}

void ViewerWidget::initializeGL() {
  r_.initialize();
  r_.setCloud(pts_, boxes_);
  fpsTimer_.start();
}

void ViewerWidget::paintGL() {
  const qreal dpr = devicePixelRatioF();
  r_.render(cam_, static_cast<int>(width() * dpr), static_cast<int>(height() * dpr));
  if (++frames_ % 60 == 0) {
    const double fps = frames_ * 1000.0 / static_cast<double>(fpsTimer_.elapsed());
    setWindowTitle(QString("roc_pc_viewer - %1 points, %2 boxes - %3 fps")
                       .arg(r_.pointCount()).arg(r_.boxCount()).arg(fps, 0, 'f', 1));
    frames_ = 0;
    fpsTimer_.restart();
  }
  update();  // continuous redraw so the title shows a live fps
}

void ViewerWidget::mousePressEvent(QMouseEvent* e) { last_ = e->pos(); }

void ViewerWidget::mouseMoveEvent(QMouseEvent* e) {
  const QPoint d = e->pos() - last_;
  last_ = e->pos();
  if (e->buttons() & Qt::LeftButton) cam_.orbit(-d.x() * 0.005f, d.y() * 0.005f);
}

void ViewerWidget::wheelEvent(QWheelEvent* e) { cam_.zoom(e->angleDelta().y() > 0 ? 0.9f : 1.1f); }

void ViewerWidget::keyPressEvent(QKeyEvent* e) {
  switch (e->key()) {
    case Qt::Key_C: r_.colorMode = 1 - r_.colorMode; break;
    case Qt::Key_Plus: r_.pointSize = std::min(r_.pointSize + 0.5f, 10.f); break;
    case Qt::Key_Minus: r_.pointSize = std::max(r_.pointSize - 0.5f, 1.f); break;
    case Qt::Key_R: r_.roundPoints = !r_.roundPoints; break;
    default: QOpenGLWidget::keyPressEvent(e);
  }
}

}  // namespace roc
