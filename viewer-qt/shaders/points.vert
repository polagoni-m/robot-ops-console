#version 330 core
layout(location = 0) in vec3 aPos;
layout(location = 1) in float aIntensity;
uniform mat4 uMvp;
uniform float uPointSize;
uniform int uColorMode;   // 0 = height, 1 = intensity
uniform vec2 uRange;      // min/max of the colour-mapped quantity
out vec3 vColor;

// Polynomial approximation of the "turbo" colormap
vec3 turbo(float t) {
  t = clamp(t, 0.0, 1.0);
  const vec4 kR = vec4(0.13572138, 4.61539260, -42.66032258, 132.13108234);
  const vec4 kG = vec4(0.09140261, 2.19418839, 4.84296658, -14.18503333);
  const vec4 kB = vec4(0.10667330, 12.64194608, -60.58204836, 110.36276771);
  const vec2 kR2 = vec2(-152.94239396, 59.28637943);
  const vec2 kG2 = vec2(4.27729857, 2.82956604);
  const vec2 kB2 = vec2(-89.90310912, 27.34824973);
  vec4 v4 = vec4(1.0, t, t * t, t * t * t);
  vec2 v2 = v4.zw * v4.z;
  return vec3(dot(v4, kR) + dot(v2, kR2), dot(v4, kG) + dot(v2, kG2), dot(v4, kB) + dot(v2, kB2));
}

void main() {
  gl_Position = uMvp * vec4(aPos, 1.0);
  gl_PointSize = uPointSize;
  float q = uColorMode == 0 ? aPos.z : aIntensity;
  vColor = turbo((q - uRange.x) / max(uRange.y - uRange.x, 1e-6));
}
