(function (root, makeSurfaceGeology) {
  'use strict';

  if (typeof module === 'object' && module.exports) module.exports = makeSurfaceGeology;
  if (root) root.surfaceGeology = makeSurfaceGeology;
})(typeof window !== 'undefined' ? window : globalThis, function surfaceGeology(bodyId, terrain, seed) {
  'use strict';

  const id = Number(bodyId);
  const coreTypes = ['rock', 'ice', 'volcanic', 'earth', 'venus', 'titan'];
  const isCore = coreTypes.includes(terrain);
  if (!Number.isFinite(id) || (id !== 502 && id !== 111955 && !isCore)) {
    throw new RangeError('surfaceGeology needs an existing body or a core terrain type');
  }

  const isEuropa = !isCore && id === 502;
  const coreSeed = Math.max(1, Math.floor(Math.abs(Number(seed))) || id || 1) >>> 0;
  const coreColors = {
    rock: [0x383a3b, 0x8a8580, 0x55504c],
    ice: [0x48616d, 0xd3e4e4, 0x9cbec8],
    volcanic: [0x1f2427, 0x68645c, 0x997052],
    earth: [0x4c493e, 0xb2a789, 0x6f7b68],
    venus: [0x46372a, 0xc19555, 0x8f6040],
    titan: [0x382a26, 0xb17950, 0x6b4740]
  };
  const targetX = isEuropa ? 5.4 : -5.4;
  const targetZ = -6;
  const pathDX = targetX;
  const pathDZ = targetZ;
  const pathLengthSq = pathDX * pathDX + pathDZ * pathDZ;
  const CELL = 3.55;
  const BENNU_CELL = 2.9;
  const TURN_COS = [1, 0.7071067811865476, 0, -0.7071067811865476];
  const TURN_SIN = [0, 0.7071067811865476, 1, 0.7071067811865476];
  const clamp01 = function (value) { return value < 0 ? 0 : value > 1 ? 1 : value; };
  const smoothstep = function (edge0, edge1, value) {
    const t = clamp01((value - edge0) / (edge1 - edge0));
    return t * t * (3 - 2 * t);
  };
  const mix = function (a, b, t) { return a + (b - a) * t; };

  function hash01(ix, iz, seed) {
    let h = (Math.imul(ix | 0, 374761393)
      + Math.imul(iz | 0, 668265263)
      + Math.imul(seed | 0, 1442695041)) | 0;
    h = Math.imul(h ^ (h >>> 13), 1274126177);
    h ^= h >>> 16;
    return (h >>> 0) / 4294967296;
  }

  function valueNoise(x, z, scale, seed) {
    const fx = x * scale;
    const fz = z * scale;
    const ix = Math.floor(fx);
    const iz = Math.floor(fz);
    const tx0 = fx - ix;
    const tz0 = fz - iz;
    const tx = tx0 * tx0 * (3 - 2 * tx0);
    const tz = tz0 * tz0 * (3 - 2 * tz0);
    const a = hash01(ix, iz, seed) * 2 - 1;
    const b = hash01(ix + 1, iz, seed) * 2 - 1;
    const c = hash01(ix, iz + 1, seed) * 2 - 1;
    const d = hash01(ix + 1, iz + 1, seed) * 2 - 1;
    return mix(mix(a, b, tx), mix(c, d, tx), tz);
  }

  function coreNoise(x, z, scale, salt) {
    return valueNoise(x, z, scale, (coreSeed + salt) | 0);
  }

  function craterRelief(x, z) {
    const cell = 12.5;
    const bx = Math.floor(x / cell), bz = Math.floor(z / cell);
    let relief = 0;
    for (let dz = -1; dz <= 1; dz++) {
      for (let dx = -1; dx <= 1; dx++) {
        const cx = bx + dx, cz = bz + dz;
        const px = (cx + .18 + .64 * hash01(cx, cz, coreSeed + 11)) * cell;
        const pz = (cz + .18 + .64 * hash01(cx, cz, coreSeed + 17)) * cell;
        const radius = 2.3 + 3.1 * hash01(cx, cz, coreSeed + 23);
        const q = Math.hypot((x - px) * (.9 + .2 * hash01(cx, cz, coreSeed + 29)), z - pz) / radius;
        const bowl = -Math.pow(1 - smoothstep(.12, 1.02, q), 1.25);
        const rim = .36 * Math.exp(-Math.pow((q - 1.03) / .17, 2));
        relief += (.21 + .22 * hash01(cx, cz, coreSeed + 31)) * bowl + rim;
      }
    }
    return Math.max(-.72, Math.min(.32, relief));
  }

  function coreHeight(x, z, detail) {
    const lod = Number.isFinite(detail) ? Math.max(.015, Math.min(1, detail)) : 1;
    const lod2 = lod * lod, lod3 = lod2 * lod;
    const broad = coreNoise(x, z, .034, 101) * .34 * lod;
    const middle = coreNoise(x, z, .105, 107) * .15 * lod2;
    const fine = coreNoise(x, z, .34, 113) * .047 * lod3;
    const craters = craterRelief(x, z) * lod2;
    const flow = coreNoise(x + 1.7 * coreNoise(x, z, .045, 127), z, .071, 131) * lod;
    if (terrain === 'ice') {
      const fracture = Math.exp(-Math.pow(Math.sin(.16 * x + .13 * z + 1.8 * coreNoise(x, z, .05, 137)) / .14, 2));
      return broad * .72 + middle * .58 + fine * .42 + .17 * coreNoise(x, z, .018, 139) * lod
        + .045 * Math.sin(.42 * x + .26 * z + flow) * lod - .052 * fracture * lod2;
    }
    if (terrain === 'volcanic') {
      const cone = Math.max(0, flow - .22);
      return broad * 1.42 + middle + fine * 1.35 + craters * .62 + .46 * cone * cone;
    }
    if (terrain === 'earth') {
      return broad * .56 + middle * .48 + fine * .30 + .13 * coreNoise(x, z, .019, 149) * lod
        + .045 * Math.sin(.07 * x + .09 * z + flow * 1.4) * lod;
    }
    if (terrain === 'venus') {
      return broad * 1.18 + middle * .86 + fine * .62 + craters * .34 + .23 * Math.max(0, flow - .26);
    }
    if (terrain === 'titan') {
      const dunes = Math.sin(.29 * x + .11 * z + 2.2 * coreNoise(x, z, .04, 151));
      return broad * .52 + middle * .48 + fine * .32 + .13 * dunes * lod + .07 * craters;
    }
    return broad + middle + fine + craters * .72;
  }

  function coreTone(x, z, detail) {
    const lod = Number.isFinite(detail) ? Math.max(.015, Math.min(1, detail)) : 1;
    const lod2 = lod * lod;
    const palette = coreColors[terrain];
    const broad = coreNoise(x, z, .042, 211) * lod;
    const fine = coreNoise(x, z, .48, 223) * lod2;
    let tone = blendTone(palette[0], palette[1], .46 + .24 * broad + .11 * fine);
    const seam = Math.pow(Math.max(0, .5 + .5 * Math.sin(.83 * x + .39 * z + 2.4 * coreNoise(x, z, .055, 227))), 7);
    const patch = smoothstep(-.25, .65, coreNoise(x, z, .095, 229));
    if (terrain === 'ice') {
      const crack = Math.exp(-Math.pow(Math.sin(.16 * x + .13 * z + 1.8 * coreNoise(x, z, .05, 137)) / .10, 2));
      tone = blendTone(tone, 0x253941, crack * .72 * lod);
      tone = blendTone(tone, palette[2], patch * .16 * lod);
    } else if (terrain === 'volcanic') {
      tone = blendTone(tone, 0x171b1d, seam * .62 * lod);
      tone = blendTone(tone, palette[2], patch * .22 * lod);
    } else if (terrain === 'earth') {
      tone = blendTone(tone, palette[2], patch * .37 * lod);
      tone = blendTone(tone, 0x777269, seam * .14 * lod);
    } else if (terrain === 'venus') {
      tone = blendTone(tone, palette[2], patch * .27 * lod);
      tone = blendTone(tone, 0x46372c, seam * .19 * lod);
    } else if (terrain === 'titan') {
      const dune = .5 + .5 * Math.sin(.31 * x + .12 * z + coreNoise(x, z, .035, 233));
      tone = blendTone(tone, palette[2], patch * .22 * lod);
      tone = blendTone(tone, 0xd09a60, Math.pow(dune, 4) * .13 * lod);
    } else {
      tone = blendTone(tone, palette[2], patch * .20 * lod);
      tone = blendTone(tone, 0x26282a, seam * .23 * lod);
    }
    return channel(tone, broad * 10 + fine * 4, 1);
  }

  function plateSample(x, z) {
    // Two broad, smooth warps make the fracture cells unequal and curved.
    const wx = x + 0.56 * valueNoise(x, z, 0.075, 521) + 1.12 * valueNoise(x, z, 0.028, 523);
    const wz = z + 0.56 * valueNoise(x, z, 0.075, 527) + 1.12 * valueNoise(x, z, 0.028, 529);
    const gx = wx / CELL;
    const gz = wz / CELL;
    const bx = Math.floor(gx);
    const bz = Math.floor(gz);
    let first = Infinity;
    let second = Infinity;
    let firstX = 0;
    let firstZ = 0;
    let secondX = 0;
    let secondZ = 0;

    for (let dz = -1; dz <= 1; dz++) {
      for (let dx = -1; dx <= 1; dx++) {
        const cx = bx + dx;
        const cz = bz + dz;
        const px = cx + 0.14 + 0.72 * hash01(cx, cz, 541);
        const pz = cz + 0.14 + 0.72 * hash01(cx, cz, 547);
        const ddx = gx - px;
        const ddz = gz - pz;
        const distSq = ddx * ddx + ddz * ddz;
        if (distSq < first) {
          second = first;
          secondX = firstX;
          secondZ = firstZ;
          first = distSq;
          firstX = cx;
          firstZ = cz;
        } else if (distSq < second) {
          second = distSq;
          secondX = cx;
          secondZ = cz;
        }
      }
    }

    const d1 = Math.sqrt(first) * CELL;
    const d2 = Math.sqrt(second) * CELL;
    return {
      edge: Math.max(0, d2 - d1) * 0.5,
      plate: hash01(firstX, firstZ, 557) * 2 - 1,
      neighbor: hash01(secondX, secondZ, 557) * 2 - 1
    };
  }

  function boulderSample(x, z) {
    const bx = Math.floor(x / BENNU_CELL);
    const bz = Math.floor(z / BENNU_CELL);
    let relief = 0;
    let cover = 0;
    let rim = 0;

    for (let dz = -1; dz <= 1; dz++) {
      for (let dx = -1; dx <= 1; dx++) {
        const cx = bx + dx;
        const cz = bz + dz;
        const jitterX = (hash01(cx, cz, 1111) - 0.5) * 1.02;
        const jitterZ = (hash01(cx, cz, 1117) - 0.5) * 1.02;
        const radiusX = 0.66 + hash01(cx, cz, 1123) * 0.49;
        const radiusZ = 0.62 + hash01(cx, cz, 1129) * 0.52;
        const amplitude = 0.12 + hash01(cx, cz, 1133) * 0.22;
        const turn = Math.floor(hash01(cx, cz, 1139) * 4);
        const cosA = TURN_COS[turn];
        const sinA = TURN_SIN[turn];
        const rx = x - (cx * BENNU_CELL + jitterX);
        const rz = z - (cz * BENNU_CELL + jitterZ);
        const along = (rx * cosA + rz * sinA) / radiusX;
        const across = (-rx * sinA + rz * cosA) / radiusZ;
        const q = Math.sqrt(along * along + across * across);
        if (q < 1) {
          const top = 1 - q * q;
          relief += amplitude * top * Math.sqrt(top);
          cover = Math.max(cover, 1 - smoothstep(0.48, 1.08, q));
        }
        const rimDistance = (q - 0.91) / 0.16;
        rim = Math.max(rim, Math.exp(-rimDistance * rimDistance));
      }
    }
    return { relief: Math.min(0.46, relief), cover, rim };
  }

  function pathDistance(x, z) {
    const t = clamp01((x * pathDX + z * pathDZ) / pathLengthSq);
    return Math.hypot(x - pathDX * t, z - pathDZ * t);
  }

  function terrainScale(x, z) {
    const pad = smoothstep(4, 6.15, Math.hypot(x, z));
    const laneDistance = pathDistance(x, z);
    const lane = 0.61 + 0.39 * smoothstep(1.25, 2.45, laneDistance);
    return { pad, lane };
  }

  function checkedCoordinate(x, z) {
    if (!Number.isFinite(x) || !Number.isFinite(z)) {
      throw new RangeError('surface coordinates must be finite metre values');
    }
  }

  function europaHeight(x, z) {
    const plate = plateSample(x, z);
    const broad = 0.20 * valueNoise(x, z, 0.038, 601)
      + 0.074 * valueNoise(x, z, 0.115, 607)
      + 0.024 * valueNoise(x, z, 0.34, 613);
    const plateLift = 0.235 * plate.plate * smoothstep(0.08, 0.78, plate.edge);
    const crack = Math.exp(-Math.pow(plate.edge / 0.105, 2));
    const shoulder = Math.exp(-Math.pow((plate.edge - 0.22) / 0.16, 2));
    const relief = broad + plateLift + 0.045 * shoulder - 0.031 * crack;
    const scale = terrainScale(x, z);
    return relief * scale.pad * scale.lane;
  }

  function bennuHeight(x, z) {
    const stones = boulderSample(x, z);
    const broad = 0.16 * valueNoise(x, z, 0.047, 1201)
      + 0.067 * valueNoise(x, z, 0.14, 1207)
      + 0.023 * valueNoise(x, z, 0.39, 1213);
    const smallRubble = 0.028 * valueNoise(x, z, 0.72, 1217);
    const scale = terrainScale(x, z);
    return scale.pad * (broad + scale.lane * (stones.relief + smallRubble));
  }

  function channel(tone, shift, amount) {
    const r = (tone >>> 16) & 255;
    const g = (tone >>> 8) & 255;
    const b = tone & 255;
    return (Math.max(0, Math.min(255, Math.round(r + shift * amount))) << 16)
      | (Math.max(0, Math.min(255, Math.round(g + shift * amount))) << 8)
      | Math.max(0, Math.min(255, Math.round(b + shift * amount)));
  }

  function blendTone(a, b, amount) {
    const t = clamp01(amount);
    const ar = (a >>> 16) & 255;
    const ag = (a >>> 8) & 255;
    const ab = a & 255;
    const br = (b >>> 16) & 255;
    const bg = (b >>> 8) & 255;
    const bb = b & 255;
    return (Math.round(mix(ar, br, t)) << 16)
      | (Math.round(mix(ag, bg, t)) << 8)
      | Math.round(mix(ab, bb, t));
  }

  function europaTone(x, z) {
    const plate = plateSample(x, z);
    const sharedEdge = 0.5 * (plate.plate + plate.neighbor);
    const plateTone = mix(sharedEdge, plate.plate, smoothstep(0.02, 0.62, plate.edge));
    const frost = 0.45 + 0.30 * plateTone + 0.12 * valueNoise(x, z, 0.052, 631);
    let tone = blendTone(0xb6c7ca, 0xe8e4d5, frost);
    const broad = valueNoise(x, z, 0.033, 641);
    const fine = valueNoise(x, z, 0.48, 643);
    tone = channel(tone, broad * 13 + fine * 3, 1);
    const rustGate = smoothstep(-0.32, 0.20, valueNoise(x, z, 0.14, 647));
    const ironBand = Math.exp(-Math.pow((plate.edge - 0.205) / 0.135, 2));
    tone = blendTone(tone, 0x896249, ironBand * rustGate * 0.82);
    const crack = 1 - smoothstep(0.018, 0.105, plate.edge);
    tone = blendTone(tone, 0x3d5157, crack * (0.58 + 0.22 * rustGate));
    return tone;
  }

  function bennuTone(x, z) {
    const stones = boulderSample(x, z);
    const broad = valueNoise(x, z, 0.038, 1301);
    const fine = valueNoise(x, z, 0.56, 1303);
    let tone = blendTone(0x201f1e, 0x403c37, 0.38 + 0.20 * broad + 0.09 * fine);
    const dust = smoothstep(0.18, 0.90, valueNoise(x, z, 0.19, 1307));
    const boulderTone = blendTone(0x393632, 0x726b61, 0.45 + 0.38 * dust + 0.12 * broad);
    tone = blendTone(tone, boulderTone, stones.cover * 0.83);
    tone = blendTone(tone, 0x171615, stones.rim * 0.24);
    const warm = Math.max(0, valueNoise(x, z, 0.095, 1313));
    tone = blendTone(tone, 0x554034, warm * (0.10 + stones.cover * 0.09));
    return tone;
  }

  function heightAt(x, z, detail) {
    checkedCoordinate(x, z);
    if (isCore) return coreHeight(x, z, detail);
    if (Math.hypot(x, z) <= 4) return 0;
    return isEuropa ? europaHeight(x, z) : bennuHeight(x, z);
  }

  function toneAt(x, z, detail) {
    checkedCoordinate(x, z);
    if (isCore) return coreTone(x, z, detail);
    return isEuropa ? europaTone(x, z) : bennuTone(x, z);
  }

  return { heightAt, toneAt };
});

;
(function () {
  'use strict';

  function createMars(options) {
    // The first step returns the controls. Only an inbound flight needs
    // further steps. A restored surface or departure is ready immediately.
    const build = assembleMars(options);
    const start = build.next();
    if (start.done) return start.value;
    const view = start.value;
    let pending = true;
    return {
      frame(dt) {
        if (pending && view.inbound()) {
          try { pending = !build.next().done; }
          catch (error) {
            pending = false;
            view.failed(error);
          }
        }
        view.frame(dt);
      },
      resetInput: view.resetInput,
      dispose() { pending = false; build.return(); view.dispose(); }
    };
  }

  // Approximate gravity in m/s². JPL planetary values and GM / mean radius²
  // for moons. https://ssd.jpl.nasa.gov/{planets/phys_par.html,sats/phys_par/}
  // Ceres and Vesta use DE440 GM and catalogue radii. Bennu uses OSIRIS-REx
  // GM 4.892 m³/s² and volume 6.16e7 m³ (Scheeres et al., PMC7323631).
  // The local model omits rotation, topography and atmospheric drag.
  const surfaceGravity = Object.freeze({
    199:3.70,299:8.87,399:9.80,499:3.71,999:.62,
    301:1.6242,401:.0057728,402:.0025026,
    501:1.7963,502:1.3147,503:1.4282,504:1.2358,
    601:.063729,602:.11345,603:.14611,604:.23199,605:.26408,606:1.3543,608:.22351,
    701:.24916,702:.24892,703:.36458,704:.35413,705:.077336,801:.7808,901:.28892,
    10001:62628.90/(469.7*469.7),10004:17288.245/(261.4*261.4),111955:.0000815
  });

function makeSunlineBeacon(T, scene, x, y, z, ground) {
  'use strict';

  const ownedGeometries = new Set();
  const ownedMaterials = new Set();
  const ownedTextures = new Set();
  const root = new T.Group();
  const panelPivot = new T.Group();
  root.add(panelPivot);

  function keepGeometry(value) {
    ownedGeometries.add(value);
    return value;
  }

  function keepMaterial(value) {
    ownedMaterials.add(value);
    return value;
  }

  function keepTexture(value) {
    ownedTextures.add(value);
    return value;
  }

  function makeBoxBatch(parts) {
    const indexedUnitBox = new T.BoxGeometry(1, 1, 1);
    const unitBox = indexedUnitBox.toNonIndexed();
    indexedUnitBox.dispose();
    const unitPositions = unitBox.getAttribute('position');
    const unitNormals = unitBox.getAttribute('normal');
    const positions = [];
    const normals = [];
    const colors = [];

    for (const part of parts) {
      const color = new T.Color(part.color);
      for (let i = 0; i < unitPositions.count; i++) {
        positions.push(
          unitPositions.getX(i) * part.sx + part.x,
          unitPositions.getY(i) * part.sy + part.y,
          unitPositions.getZ(i) * part.sz + part.z
        );
        normals.push(unitNormals.getX(i), unitNormals.getY(i), unitNormals.getZ(i));
        colors.push(color.r, color.g, color.b);
      }
    }

    unitBox.dispose();
    const geometry = keepGeometry(new T.BufferGeometry());
    geometry.setAttribute('position', new T.Float32BufferAttribute(positions, 3));
    geometry.setAttribute('normal', new T.Float32BufferAttribute(normals, 3));
    geometry.setAttribute('color', new T.Float32BufferAttribute(colors, 3));
    geometry.computeBoundingSphere();
    return geometry;
  }

  function boxPart(x0, y0, z0, sx, sy, sz, color) {
    return { x: x0, y: y0, z: z0, sx, sy, sz, color };
  }

  function makeGroundShadowGeometry(centerX, centerZ, radiusAlong, radiusAcross, dirX, dirZ, segments) {
    const geometry = keepGeometry(new T.BufferGeometry());
    const positions = [centerX, sampleGroundOffset(centerX, centerZ) + 0.004, centerZ];
    const uvs = [0.5, 0.5];
    const indices = [];
    const perpX = dirZ;
    const perpZ = -dirX;
    for (let i = 0; i < segments; i++) {
      const angle = i * Math.PI * 2 / segments;
      const u = Math.cos(angle);
      const v = Math.sin(angle);
      const localX = centerX + dirX * radiusAlong * u + perpX * radiusAcross * v;
      const localZ = centerZ + dirZ * radiusAlong * u + perpZ * radiusAcross * v;
      positions.push(localX, sampleGroundOffset(localX, localZ) + 0.004, localZ);
      uvs.push(0.5 + 0.5 * u, 0.5 + 0.5 * v);
    }
    for (let i = 0; i < segments; i++) indices.push(0, i + 1, (i + 1) % segments + 1);
    geometry.setAttribute('position', new T.Float32BufferAttribute(positions, 3));
    geometry.setAttribute('uv', new T.Float32BufferAttribute(uvs, 2));
    geometry.setIndex(indices);
    geometry.computeVertexNormals();
    geometry.computeBoundingSphere();
    return geometry;
  }

  function placeStrut(mesh, index, start, end, radialScale, helper, axis) {
    const dx = end[0] - start[0];
    const dy = end[1] - start[1];
    const dz = end[2] - start[2];
    const length = Math.sqrt(dx * dx + dy * dy + dz * dz);
    if (length < 1e-5) return;
    helper.position.set(
      (start[0] + end[0]) * 0.5,
      (start[1] + end[1]) * 0.5,
      (start[2] + end[2]) * 0.5
    );
    helper.quaternion.setFromUnitVectors(axis, new T.Vector3(dx / length, dy / length, dz / length));
    helper.scale.set(radialScale, length, radialScale);
    helper.updateMatrix();
    mesh.setMatrixAt(index, helper.matrix);
  }

  const px = Number.isFinite(Number(x)) ? Number(x) : 0;
  const py = Number.isFinite(Number(y)) ? Number(y) : 0;
  const pz = Number.isFinite(Number(z)) ? Number(z) : 0;
  const rootYaw = Math.PI / 4;
  const yawCos = Math.cos(rootYaw);
  const yawSin = Math.sin(rootYaw);
  root.position.set(px, py, pz);
  // The local front face points along +Z, toward the camera approach from +X,+Z.
  root.rotation.y = rootYaw;

  // The callback returns the terrain's local world-space elevation in metres.
  function sampleGroundOffset(localX, localZ) {
    if (typeof ground !== 'function') return 0;
    const worldX = px + yawCos * localX + yawSin * localZ;
    const worldZ = pz - yawSin * localX + yawCos * localZ;
    try {
      const height = Number(ground(worldX, worldZ));
      return Number.isFinite(height) ? height - py : 0;
    } catch (_) {
      return 0;
    }
  }

  const shadowSize = 32;
  const shadowPixels = new Uint8Array(shadowSize * shadowSize * 4);
  for (let v = 0; v < shadowSize; v++) {
    for (let u = 0; u < shadowSize; u++) {
      const radius = Math.hypot((u + 0.5) / shadowSize * 2 - 1, (v + 0.5) / shadowSize * 2 - 1);
      const t = Math.max(0, Math.min(1, (radius - 0.28) / 0.72));
      const alpha = Math.round((1 - t * t * (3 - 2 * t)) * 255);
      const offset = (v * shadowSize + u) * 4;
      shadowPixels[offset] = 255;
      shadowPixels[offset + 1] = alpha;
      shadowPixels[offset + 2] = 255;
      shadowPixels[offset + 3] = 255;
    }
  }
  const shadowAlpha = keepTexture(new T.DataTexture(
    shadowPixels, shadowSize, shadowSize, T.RGBAFormat, T.UnsignedByteType
  ));
  shadowAlpha.minFilter = T.LinearMipmapLinearFilter;
  shadowAlpha.magFilter = T.LinearFilter;
  shadowAlpha.generateMipmaps = true;
  shadowAlpha.needsUpdate = true;
  const contactShadowMaterial = keepMaterial(new T.MeshBasicMaterial({
    color: 0x0a0d11,
    alphaMap: shadowAlpha,
    transparent: true,
    opacity: 0.34,
    depthWrite: false,
    side: T.DoubleSide,
    toneMapped: false
  }));
  const castShadowMaterial = keepMaterial(new T.MeshBasicMaterial({
    color: 0x090c10,
    alphaMap: shadowAlpha,
    transparent: true,
    opacity: 0.38,
    depthWrite: false,
    side: T.DoubleSide,
    toneMapped: false
  }));
  const contactShadow = new T.Mesh(
    makeGroundShadowGeometry(0, 0, 0.56, 0.48, 1, 0, 32),
    contactShadowMaterial
  );
  contactShadow.renderOrder = 1;
  root.add(contactShadow);

  // The Mars key light is at (+X,+Y,-Z). Put the long shadow away from it.
  const sun = new T.Vector3(24, 32, -14).normalize();
  const shadowWorldLength = Math.hypot(sun.x, sun.z) || 1;
  const shadowWorldX = -sun.x / shadowWorldLength;
  const shadowWorldZ = -sun.z / shadowWorldLength;
  const shadowDirX = yawCos * shadowWorldX - yawSin * shadowWorldZ;
  const shadowDirZ = yawSin * shadowWorldX + yawCos * shadowWorldZ;
  const castShadow = new T.Mesh(
    makeGroundShadowGeometry(shadowDirX * 0.58, shadowDirZ * 0.58,
      0.98, 0.47, shadowDirX, shadowDirZ, 40),
    castShadowMaterial
  );
  castShadow.renderOrder = 1;
  root.add(castShadow);

  const graphite = keepMaterial(new T.MeshStandardMaterial({
    color: 0x252d32,
    roughness: 0.73,
    metalness: 0.18
  }));
  const strutGeometry = keepGeometry(new T.CylinderGeometry(0.016, 0.016, 1, 8, 1));
  const struts = new T.InstancedMesh(strutGeometry, graphite, 10);
  struts.castShadow = true;
  struts.receiveShadow = true;
  const helper = new T.Object3D();
  const upAxis = new T.Vector3(0, 1, 0);
  const strutEnds = [];
  const legSamples = [];
  for (let leg = 0; leg < 3; leg++) {
    const angle = leg * Math.PI * 2 / 3;
    const dirX = Math.sin(angle);
    const dirZ = Math.cos(angle);
    const anchor = [dirX * 0.145, 0.805, dirZ * 0.145];
    const footX = dirX * 0.5;
    const footZ = dirZ * 0.5;
    const footGround = sampleGroundOffset(footX, footZ);
    const kneeY = 0.382 + Math.max(-0.22, Math.min(0.22, footGround)) * 0.48;
    const knee = [dirX * 0.345, kneeY, dirZ * 0.345];
    const padTop = [footX, footGround + 0.04, footZ];
    legSamples.push({ footX, footZ, footGround, kneeY });
    strutEnds.push([anchor, knee, 1.08], [knee, padTop, 0.94]);
  }
  strutEnds.push(
    [[-0.145, 1.06, -0.085], [-0.145, 1.425, -0.085], 0.72],
    [[0.20, 1.025, -0.13], [0.34, 1.055, -0.005], 0.85],
    [[0.20, 1.025, 0.13], [0.34, 1.055, -0.005], 0.85],
    [[0.06, 1.055, -0.005], [0.62, 1.055, -0.005], 0.82]
  );
  for (let i = 0; i < strutEnds.length; i++) {
    placeStrut(struts, i, strutEnds[i][0], strutEnds[i][1], strutEnds[i][2], helper, upAxis);
  }
  struts.instanceMatrix.needsUpdate = true;
  struts.computeBoundingSphere();
  root.add(struts);

  const sphereGeometry = keepGeometry(new T.SphereGeometry(1, 12, 8));
  const fastenerMaterial = keepMaterial(new T.MeshStandardMaterial({
    color: 0x7f8d92,
    roughness: 0.42,
    metalness: 0.46
  }));
  function addFasteners(parent, points) {
    const mesh = new T.InstancedMesh(sphereGeometry, fastenerMaterial, points.length);
    const item = new T.Object3D();
    for (let i = 0; i < points.length; i++) {
      const point = points[i];
      item.position.set(point[0], point[1], point[2]);
      item.scale.setScalar(point[3]);
      item.updateMatrix();
      mesh.setMatrixAt(i, item.matrix);
    }
    mesh.instanceMatrix.needsUpdate = true;
    mesh.computeBoundingSphere();
    mesh.castShadow = true;
    parent.add(mesh);
    return mesh;
  }

  const joints = new T.InstancedMesh(sphereGeometry, graphite, 3);
  const kneeSphere = new T.Object3D();
  for (let leg = 0; leg < 3; leg++) {
    const angle = leg * Math.PI * 2 / 3;
    kneeSphere.position.set(
      Math.sin(angle) * 0.345,
      legSamples[leg].kneeY,
      Math.cos(angle) * 0.345
    );
    kneeSphere.scale.setScalar(0.039);
    kneeSphere.updateMatrix();
    joints.setMatrixAt(leg, kneeSphere.matrix);
  }
  joints.instanceMatrix.needsUpdate = true;
  joints.computeBoundingSphere();
  joints.castShadow = true;
  root.add(joints);

  const footMaterial = keepMaterial(new T.MeshStandardMaterial({
    color: 0x92999a,
    roughness: 0.82,
    metalness: 0.12
  }));
  const footGeometry = keepGeometry(new T.CylinderGeometry(0.088, 0.088, 0.036, 12, 1));
  const feet = new T.InstancedMesh(footGeometry, footMaterial, 3);
  const foot = new T.Object3D();
  for (let leg = 0; leg < 3; leg++) {
    const sample = legSamples[leg];
    foot.position.set(sample.footX, sample.footGround + 0.018, sample.footZ);
    foot.updateMatrix();
    feet.setMatrixAt(leg, foot.matrix);
  }
  feet.instanceMatrix.needsUpdate = true;
  feet.computeBoundingSphere();
  feet.castShadow = true;
  feet.receiveShadow = true;
  root.add(feet);

  const housingParts = [
    boxPart(0, 0.925, 0, 0.48, 0.30, 0.38, 0xe2e5df),
    boxPart(0, 1.087, 0, 0.36, 0.045, 0.31, 0xd7ddd9),
    boxPart(0.005, 0.938, 0.198, 0.265, 0.17, 0.016, 0x29343a),
    boxPart(0.005, 0.938, 0.208, 0.221, 0.129, 0.007, 0x101a21),
    boxPart(0, 0.806, 0.2, 0.33, 0.018, 0.012, 0xb78543),
    boxPart(-0.19, 0.927, 0.2, 0.014, 0.205, 0.012, 0xb78543),
    boxPart(0.20, 0.927, 0.2, 0.014, 0.205, 0.012, 0xb78543),
    boxPart(-0.145, 1.465, -0.085, 0.17, 0.075, 0.12, 0xe3e5df),
    boxPart(-0.145, 1.465, -0.019, 0.119, 0.045, 0.012, 0x29353c),
    boxPart(-0.145, 1.422, -0.085, 0.10, 0.018, 0.095, 0xb78543),
    boxPart(-0.243, 0.932, -0.005, 0.012, 0.208, 0.25, 0xb78543),
    boxPart(0.243, 0.932, -0.005, 0.012, 0.208, 0.25, 0xb78543),
    boxPart(0, 1.112, 0, 0.31, 0.008, 0.26, 0xb78543)
  ];
  const housingGeometry = makeBoxBatch(housingParts);
  const housingMaterial = keepMaterial(new T.MeshStandardMaterial({
    color: 0xffffff,
    vertexColors: true,
    roughness: 0.72,
    metalness: 0.12
  }));
  const housing = new T.Mesh(housingGeometry, housingMaterial);
  housing.castShadow = true;
  housing.receiveShadow = true;
  root.add(housing);
  addFasteners(root, [
    [-0.116, 0.865, 0.214, 0.010], [0.126, 0.865, 0.214, 0.010],
    [-0.116, 1.011, 0.214, 0.010], [0.126, 1.011, 0.214, 0.010]
  ]);

  const lensMaterial = keepMaterial(new T.MeshStandardMaterial({
    color: 0x8ea9b5,
    emissive: 0x102d39,
    emissiveIntensity: 0.16,
    roughness: 0.24,
    metalness: 0.36
  }));
  const lenses = new T.InstancedMesh(sphereGeometry, lensMaterial, 2);
  const lens = new T.Object3D();
  lens.position.set(0.005, 0.938, 0.218);
  lens.scale.set(0.027, 0.027, 0.009);
  lens.updateMatrix();
  lenses.setMatrixAt(0, lens.matrix);
  lens.position.set(-0.145, 1.465, -0.009);
  lens.scale.set(0.024, 0.024, 0.008);
  lens.updateMatrix();
  lenses.setMatrixAt(1, lens.matrix);
  lenses.instanceMatrix.needsUpdate = true;
  lenses.computeBoundingSphere();
  root.add(lenses);

  const panelParts = [
    boxPart(0, 0.225, 0, 0.56, 0.45, 0.024, 0x112d47),
    boxPart(-0.273, 0.225, 0.015, 0.014, 0.45, 0.007, 0xa7b5b9),
    boxPart(0.273, 0.225, 0.015, 0.014, 0.45, 0.007, 0xa7b5b9),
    boxPart(0, 0.007, 0.015, 0.56, 0.014, 0.007, 0xa7b5b9),
    boxPart(0, 0.443, 0.015, 0.56, 0.014, 0.007, 0xa7b5b9),
    boxPart(0, 0.225, -0.019, 0.54, 0.43, 0.008, 0x253945)
  ];
  const panelGeometry = makeBoxBatch(panelParts);
  const panelMaterial = keepMaterial(new T.MeshStandardMaterial({
    color: 0xffffff,
    vertexColors: true,
    roughness: 0.63,
    metalness: 0.24
  }));
  const panel = new T.Mesh(panelGeometry, panelMaterial);
  panelPivot.position.set(0.34, 1.055, -0.005);
  panelPivot.add(panel);
  panel.castShadow = true;
  panel.receiveShadow = true;
  addFasteners(panelPivot, [
    [-0.268, 0.032, 0.022, 0.008], [0.268, 0.032, 0.022, 0.008],
    [-0.268, 0.418, 0.022, 0.008], [0.268, 0.418, 0.022, 0.008]
  ]);

  const cellMaterial = keepMaterial(new T.MeshStandardMaterial({
    color: 0xffffff,
    roughness: 0.4,
    metalness: 0.52
  }));
  const cellGeometry = keepGeometry(new T.BoxGeometry(0.097, 0.066, 0.004));
  const cells = new T.InstancedMesh(cellGeometry, cellMaterial, 20);
  const cell = new T.Object3D();
  const cellColors = [0x8ba0aa, 0xb2c0c2, 0x758b98, 0x9cabb0];
  let cellIndex = 0;
  for (let row = 0; row < 5; row++) {
    for (let column = 0; column < 4; column++) {
      cell.position.set(
        -0.2165 + column * 0.112,
        0.069 + row * 0.078,
        0.014
      );
      cell.updateMatrix();
      cells.setMatrixAt(cellIndex, cell.matrix);
      cells.setColorAt(cellIndex, new T.Color(cellColors[(row * 3 + column) % cellColors.length]));
      cellIndex++;
    }
  }
  cells.instanceMatrix.needsUpdate = true;
  if (cells.instanceColor) cells.instanceColor.needsUpdate = true;
  cells.computeBoundingSphere();
  cells.castShadow = true;
  panelPivot.add(cells);

  const statusMaterial = keepMaterial(new T.MeshStandardMaterial({
    color: 0xffa84a,
    emissive: 0xff7c28,
    emissiveIntensity: 0.4,
    roughness: 0.32,
    metalness: 0.04
  }));
  const statusBeacon = new T.Mesh(sphereGeometry, statusMaterial);
  statusBeacon.position.set(0.145, 1.115, 0.155);
  statusBeacon.scale.setScalar(0.024);
  statusBeacon.castShadow = true;
  root.add(statusBeacon);

  scene.add(root);

  let disposed = false;
  let previousAngle = NaN;
  let previousLive = null;

  function update(angle, live) {
    if (disposed) return;
    const degrees = Number(angle);
    const safeDegrees = Number.isFinite(degrees) ? Math.max(-60, Math.min(60, degrees)) : 0;
    if (safeDegrees !== previousAngle) {
      panelPivot.rotation.x = safeDegrees * Math.PI / 180;
      previousAngle = safeDegrees;
    }
    const isLive = !!live;
    if (isLive !== previousLive) {
      statusMaterial.color.setHex(isLive ? 0x73edbd : 0xffa84a);
      statusMaterial.emissive.setHex(isLive ? 0x36c99a : 0xff7c28);
      statusMaterial.emissiveIntensity = isLive ? 0.58 : 0.4;
      previousLive = isLive;
    }
  }

  function dispose() {
    if (disposed) return;
    disposed = true;
    if (root.parent) root.parent.remove(root);
    for (const geometry of ownedGeometries) geometry.dispose();
    for (const material of ownedMaterials) material.dispose();
    for (const texture of ownedTextures) texture.dispose();
    ownedGeometries.clear();
    ownedMaterials.clear();
    ownedTextures.clear();
  }

  update(0, false);
  return { update, dispose };
}

  // The calibration uses the same relay and terrain as the walking view.
  function mountSunline({T,scene,root,ui,player,ground,options,saveSurfacePose,releaseAll,showMessage,go,transfer}) {
    const job=options.sunline, x=-3, z=-3.5, y=ground(x,z);
    const model=makeSunlineBeacon(T,scene,x,y,z,ground);
    const dock=document.createElement('div'), box=document.createElement('dialog');
    dock.className='sunRoute';
    dock.innerHTML='<button type="button" data-sun-walk>Walk to relay</button><button type="button" data-sun-tune>Tilt panel</button>';
    dock.hidden=true;
    root.querySelector('.px-mars-mission').append(dock);
    const [walk,tune]=dock.children;
    const status=document.createElement('span');
    status.textContent='Relay online · Return to ship';dock.append(status);
    box.className='sunAdjust';
    box.setAttribute('aria-label','Solar relay calibration');
    box.innerHTML='<div class="sunMeter"><b>Relay</b><span aria-live="polite"></span><button type="button" data-sun-leave aria-label="Cancel calibration">×</button></div>'+
     '<div class="sunTrack"><input aria-label="Panel tilt" type="range" min="-60" max="60" step="5" value="0" data-sun-angle><button type="button" data-sun-lock>Lock</button></div>';
    root.append(box);
    const angle=box.querySelector('input'), title=box.querySelector('b'), power=box.querySelector('span');
    const lock=box.querySelector('[data-sun-lock]'), leave=box.querySelector('[data-sun-leave]');
    const service=job.service;
    if(service){
      root.classList.add('sunService');
      walk.textContent='Walk to O₂ relay';
      tune.textContent='Use relay';
      box.setAttribute('aria-label','Relay reserve · One transfer per landing');
    }
    const targets=service?[job.east?30:-30]:job.east?[35,-20]:[-35,20];
    const parked=job.east?-20:20;
    let low=false, online=job.done(), step=0, available=false, lastState='';
    let tank=100;
    const resetPanel=()=>model.update(online||service?parked:0,!!(online||service));
    const close=()=>{
      if(box.open)box.close();
      root.classList.remove('sunTuning');
      resetPanel();
    };
    const near=()=>Math.hypot(player.x-x,player.z-z)<2.1;
    function readout(){
      const deg=Number(angle.value), diff=targets[step]-deg;
      const watts=Math.max(0,Math.round(240*Math.cos(diff*Math.PI/180)));
      const aligned=Math.abs(diff)<=5;
      if(service){
        const {air,energy}=job.supply(tank);
        title.textContent=[air>0?'O₂ '+Math.ceil(tank)+' → '+Math.ceil(tank+air)+'%':'',
          energy>0?'+'+(Math.round(energy*10)/10)+' energy':''].filter(Boolean).join('  ·  ');
      }else title.textContent=(step?'Dusk':'Dawn')+' · '+deg+'°';
      power.textContent=watts+' W  '+(aligned?'· Peak':diff>0?'→ Tilt right':'← Tilt left');
      angle.setAttribute('aria-valuetext',deg+' degrees, '+power.textContent);
      angle.style.setProperty('--sun-power',watts/2.4+'%');
      lock.disabled=!aligned;
      lock.textContent=service?'Transfer':step?'Connect':'Lock';
      model.update(deg,!!service);
    }
    walk.onclick=()=>{if(available&&!online&&!near())go(x,z+1)};
    tune.onclick=()=>{
      if(!available||online||!near()||box.open)return;
      releaseAll();
      player.yaw=Math.atan2(x-player.x,player.z-z);
      step=0;angle.value='0';readout();
      root.classList.add('sunTuning');
      box.showModal();angle.focus({preventScroll:true});
    };
    box.oncancel=e=>{e.preventDefault();close()};
    leave.onclick=close;
    angle.oninput=readout;
    lock.onclick=()=>{
      if(!box.open||!available||!near()||online||lock.disabled)return;
      if(service){
        if(job.used())return;
        if(!transfer()){
          power.textContent='Save failed';
          lock.textContent='Retry';
          return;
        }
        available=false;
        close();
        ui.board.focus({preventScroll:true});
        showMessage('Transfer complete · '+title.textContent);
        return;
      }
      if(!step){step=1;readout();angle.focus({preventScroll:true});return}
      if(!saveSurfacePose()||!job.finish()){
        power.textContent='Save failed';
        lock.textContent='Retry';
        return;
      }
      online=true;model.update(Number(angle.value),true);
      close();
      ui.board.focus({preventScroll:true});
      showMessage('Relay online · Return to ship');
    };
    resetPanel();
    return {
      tuning:()=>box.open,
      degrees:()=>Number(angle.value),
      aligned:()=>box.open&&!lock.disabled,
      compose(camera){
        if(!box.open)return;
        const dx=player.x-x,dz=player.z-z;
        const span=Math.hypot(dx,dz);
        const fx=span>.05?dx/span:0,fz=span>.05?dz/span:1;
        const d=(camera.aspect>2?2.56:2.33)+Math.max(0,span-1.1)*.32;
        camera.position.set(x+fz*d-fx*.46,y+1.53,z-fx*d-fz*.46);
        camera.lookAt(x+dx*.38,y+.82,z+dz*.38);
      },
      tick({busy,walking,oxygen}){
        available=!busy&&!walking&&oxygen>10;
        if(service){
          tank=Math.round(oxygen*1000)/1000;
          if(job.used()||tank>=100&&!job.supply(tank).energy)available=false;
        }
        if(low!==(oxygen<=25)){
          low=oxygen<=25;
          root.classList.toggle('sunLow',low);
        }
        const at=near();
        if(box.open&&(!at||!available))close();
        const state=!available?'':online?'report':at?'tune':service&&(oxygen>65||oxygen<=25)?'':'walk';
        if(state===lastState)return;
        lastState=state;
        root.classList.toggle('sunActive',!!state);
        dock.hidden=!state;
        status.hidden=state!=='report';
        walk.hidden=state!=='walk';tune.hidden=state!=='tune';
      },
      dispose(){
        close();box.remove();dock.remove();model.dispose();
      }
    };
  }

  function* assembleMars(options) {
    const T = options.T;
    const renderer = options.renderer;
    const host = options.host;
    const field = options.field;
    // The first descent HUD uses these limits before terrain assembly yields.
    const scanSeconds = options.steadyScan ? 1.10 : 1.55;
    const scanLimit = options.steadyScan ? 0.60 : 0.48;
    const saveState = options.saveState;
    const leave = options.leave;
    const suit = options.suit;
    const tell = options.tell || function () {};
    const mobile = !!options.mobile;
    const clamp = T.MathUtils.clamp;
    const lerp = T.MathUtils.lerp;
    const requestedSite = options.site && typeof options.site === 'object' ? options.site : null;
    const body=requestedSite?.body||499;
    const remote=body!==499, icy=body===502;
    const coreWorld=remote&&requestedSite?.resource==='core';
    // JPL mean semi-major axes (km). Site coordinates and viewing longitudes
    // are illustrative. Each local sky is fixed relative to the terrain.
    const joveSite = {
      501:[421800,-1.12,.194,.548],
      502:[671100,.22,.138,.508],
      503:[1070400,-.79,.134,.538],
      504:[1882700,-1.21,.133,.492]
    }[body];
    let optics = null;
    const validCoreTerrains=['rock','ice','volcanic','earth','venus','titan'];
    const coreTerrain=coreWorld&&validCoreTerrains.includes(requestedSite.terrain)?requestedSite.terrain:'rock';
    const radiusValue=Number(requestedSite?.radius);
    const coreRadiusKm=coreWorld&&Number.isFinite(radiusValue)&&radiusValue>0?Math.min(radiusValue,100000000):2439.7;
    const radiusMetres=Math.max(1,coreRadiusKm*1000);
    // Other minor bodies have no mass in this catalogue. These two densities
    // are game assumptions in kg/m³. Identify the estimate in the report.
    const gravityKnown=Object.hasOwn(surfaceGravity,body);
    const gravity=gravityKnown ? surfaceGravity[body] :
      4*Math.PI/3*6.67430e-11*radiusMetres*(coreTerrain==='ice'?1200:2300);
    // Solve for launch speed to land the large chips in the authored sockets.
    // On tiny bodies aim them down to limit the local animation to five seconds.
    const flightScale=Math.min(7.95,Math.sqrt(surfaceGravity[499]/gravity));
    const breakSeconds=.64*Math.min(1,flightScale);
    let settleSeconds=breakSeconds;
    const rawSeed=Number(requestedSite?.seed);
    const coreSeed=Number.isSafeInteger(rawSeed)&&rawSeed>0?rawSeed:Math.max(1,Number(body)||1);
    const coreVisualProfiles={
      rock:{skyTop:0x05080e,skyHorizon:0x19232c,fog:0x272b30,ground:0x565655,shades:[0x8a8580,0x424447,0x66615d,0xa49c8f],seam:0xc39a67,atmosphere:0},
      ice:{skyTop:0x050a12,skyHorizon:0x1c3440,fog:0x34434a,ground:0x92adb6,shades:[0xd3e4e4,0x526973,0x86a8b2,0xb9d3d8],seam:0x8bd4e8,atmosphere:0},
      volcanic:{skyTop:0x080808,skyHorizon:0x241d1a,fog:0x29211c,ground:0x4a4641,shades:[0x5a5752,0x272a2b,0x3a3c3d,0x797064],seam:0xc87347,atmosphere:0},
      earth:{skyTop:0x205b9b,skyHorizon:0x93c7dc,fog:0x8eb5cb,ground:0x797d6c,shades:[0x8d8d81,0x4d514c,0x656b5c,0xa7a18c],seam:0x9fa985,atmosphere:1},
      venus:{skyTop:0x9a6837,skyHorizon:0xe1ae69,fog:0xb58756,ground:0x94714d,shades:[0xb49668,0x514638,0x756046,0xd0ab70],seam:0xd59a54,atmosphere:1.8},
      titan:{skyTop:0x5c3d2c,skyHorizon:0xc98d58,fog:0xa9744b,ground:0x785343,shades:[0x9b6e4c,0x49332d,0x715043,0xc18a5b],seam:0xd19b5d,atmosphere:1.45}
    };
    const coreVisual=coreWorld?coreVisualProfiles[coreTerrain]:null;
    const geology=remote?(coreWorld?window.surfaceGeology(body,coreTerrain,coreSeed):window.surfaceGeology(body)):null;
    const world=coreWorld&&typeof requestedSite.world==='string'&&requestedSite.world.trim()
      ?requestedSite.world.trim():coreWorld?'Unnamed body':icy?'Europa':remote?'Bennu':'Mars';
    const resource=remote?requestedSite.resource:'clay';
    const recipe=coreWorld?'sample display':icy?'ice light':remote?'stool':'planter';
    const isCinder = !!requestedSite && requestedSite.id === 'cinder-vale';
    const siteId = remote ? requestedSite.id : isCinder ? 'cinder-vale' : 'ember-ridge';
    const siteName = requestedSite && requestedSite.id === siteId && typeof requestedSite.name === 'string'
      ? requestedSite.name : coreWorld ? world : isCinder ? 'Cinder Vale' : 'Ember Ridge';
    const depositNoun = coreWorld ? 'core seam' : remote ? resource+' seam' : isCinder ? 'ochre clay seam' : 'amber outcrop';
    const targetShortName = remote ? resource.toUpperCase()+' SEAM' : isCinder ? 'SEAM' : 'OUTCROP';
    const scannerIntro = coreWorld ? 'Scan the marked core seam.' : remote ? 'Scan the marked outcrop.' : isCinder ? 'Ochre clay seam · scanner readout required' : 'Clay deposit · scanner readout required';
    const fallbackDeposit = isCinder
      ? { id: 'mars:' + siteId + ':clay-01', x: -5.4, z: -10.2, total: 3 }
      : { id: 'mars:' + siteId + ':clay-01', x: 5.2, z: -5.0, total: 3 };
    const suppliedDeposit = requestedSite && requestedSite.deposit;
    const siteDeposit = {
      id: suppliedDeposit && typeof suppliedDeposit.id === 'string' ? suppliedDeposit.id : fallbackDeposit.id,
      x: suppliedDeposit && Number.isFinite(Number(suppliedDeposit.x)) ? Number(suppliedDeposit.x) : fallbackDeposit.x,
      z: suppliedDeposit && Number.isFinite(Number(suppliedDeposit.z)) ? Number(suppliedDeposit.z) : fallbackDeposit.z,
      total: fallbackDeposit.total
    };
    function escapeHtml(value) {
      return String(value).replace(/[&<>"']/g, function (character) {
        return ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'})[character];
      });
    }
    const worldHtml=escapeHtml(world.toUpperCase());
    const siteNameHtml=escapeHtml(siteName.toUpperCase());
    function seedNumber(value) {
      if (value === undefined || value === null || value === '') return 0;
      if (Number.isFinite(Number(value))) return Number(value) >>> 0;
      const text = String(value);
      let hash = 2166136261;
      for (let i = 0; i < text.length; i++) hash = Math.imul(hash ^ text.charCodeAt(i), 16777619);
      return hash >>> 0;
    }
    // Keep the original Ember sequence and noise fields unchanged.
    const siteSeedSalt = coreWorld ? seedNumber(coreSeed) : isCinder ? seedNumber(requestedSite.seed) : 0;
    const seamState = options.seam && typeof options.seam === 'object' ? options.seam : field;
    const startingMined = seamState.mined === undefined ? field.mined : seamState.mined;
    const startingScanned = seamState.scanned === undefined ? field.scanned : seamState.scanned;

    const root = document.createElement('div');
    root.className = 'px-mars';
    root.tabIndex = 0;
    root.setAttribute('aria-label', world+' expedition controls');
    root.innerHTML = `
      <div class="px-mars-look" aria-hidden="true"></div>
      <div class="px-mars-head">
        <section class="px-mars-card px-mars-mission">
          <div class="px-mars-eyebrow"><span class="px-mars-signal"></span> ASTER FIELD SYSTEMS</div>
          <strong>${siteNameHtml}</strong>
          <span class="px-mars-phase">${worldHtml} · FIELD EXPEDITION</span>
          <div class="px-mars-quest" role="status" aria-live="polite" aria-atomic="true" aria-label="Next action">
            <span class="px-mars-quest-icon" aria-hidden="true">◌</span>
            <div class="px-mars-quest-copy"><span class="px-mars-quest-label">NEXT ACTION</span>
              <strong class="px-mars-quest-title">LANDING IN PROGRESS</strong>
              <span class="px-mars-quest-note">Touchdown at ${siteNameHtml} is underway.</span></div>
          </div>
        </section>
        <section class="px-mars-card px-mars-pack" aria-live="polite">
          <div class="px-mars-eyebrow">FIELD CARGO</div>
          <strong><span class="px-mars-clay">0</span><small> / 3 <span>${resource.toUpperCase()}</span></small></strong>
          <span class="px-mars-pack-note">${icy?'1 ice → light or 2 L water':'1 '+resource+' per '+recipe}</span>
          <button class="px-field-open" type="button" aria-label="Field report. Oxygen 100 percent. Press R." aria-haspopup="dialog" aria-keyshortcuts="R">
            <svg aria-hidden="true" viewBox="0 0 24 24"><path d="M7 3.75h7l4 4v12.5H7z"/><path d="M14 3.75v4h4M10 12h5M10 15.5h5"/><circle cx="16.8" cy="16.9" r="3.1"/><path d="m19 19.1 2 2"/></svg>
            <span class="px-field-oxygen">O₂ 100%</span>
          </button>
        </section>
      </div>
      <section class="px-mars-readout px-mars-card">
        <div class="px-mars-eyebrow">SURVEY TARGET</div>
        <strong class="px-mars-target-name">UNSCANNED ${targetShortName}</strong>
        <div class="px-mars-target-line"><span class="px-mars-range">RANGE —</span><span class="px-mars-aim">ALIGN</span></div>
        <div class="px-mars-meter"><i></i></div>
        <p class="px-mars-target-copy" aria-live="polite">${scannerIntro}</p>
      </section>
      <div class="px-mars-reticle" aria-hidden="true"><i></i><b></b></div>
      <div class="px-mars-direction" role="group" aria-label="Ship direction and distance"><span aria-hidden="true">SHIP</span><b aria-hidden="true"></b><strong>— m</strong>
        <button id="relaySurface" class="px-surface-relay" type="button" aria-label="Open surface relay" title="Surface relay · V" aria-haspopup="dialog" aria-keyshortcuts="V">
          <svg viewBox="0 0 24 24" width="23" height="23" aria-hidden="true" fill="none" stroke="currentColor" stroke-width="1.6"><circle cx="12" cy="12" r="10"/><circle cx="12" cy="12" r="3"/><path d="M12 2v7m0 6v7M3.34 7 9.4 10.5m5.2 3 6.06 3.5M3.34 17l6.06-3.5m5.2-3L20.66 7"/></svg>
        </button>
      </div>
      <div class="px-mars-message" role="status" aria-live="polite"></div>
      <footer class="px-mars-foot">
        <div class="px-mars-help"></div>
        <div class="px-mars-actions">
          <button class="px-mars-action px-mars-scan" type="button"><span class="px-mars-button-icon">◎</span><span>SCAN</span><kbd>F</kbd></button>
          <button class="px-mars-action px-mars-drill" type="button"><span class="px-mars-button-icon">⌁</span><span>HOLD TO DRILL</span><kbd>SPACE</kbd></button>
          <button class="px-mars-action px-mars-board" type="button"><span class="px-mars-button-icon">↗</span><span>WALK TO SHIP</span><kbd>ENTER</kbd></button>
        </div>
      </footer>
      <div class="px-mars-pad" role="group" aria-label="Walk and turn">
        <button type="button" data-mars-hold="forward" aria-label="Walk forward">▲</button>
        <button type="button" data-mars-hold="left" aria-label="Turn left">◀</button>
        <button type="button" data-mars-hold="back" aria-label="Walk backward">▼</button>
        <button type="button" data-mars-hold="right" aria-label="Turn right">▶</button>
      </div>
      <dialog class="px-field-report" aria-label="Field report">
        <div class="px-field-report-panel">
          <div class="px-field-report-head">
            <div><span class="px-field-report-kicker">LUNA FIELD SYSTEMS</span><h2>Field report</h2></div>
            <button class="px-field-view" type="button" data-field-view="route" hidden aria-controls="fieldMap" aria-pressed="false">
              <svg aria-hidden="true" viewBox="0 0 24 24"><circle cx="5" cy="18" r="2.5"/><circle cx="19" cy="6" r="2.5"/><path d="M7.5 18H16a3 3 0 0 0 0-6H8a3 3 0 0 1 0-6h8.5"/></svg><span>Route</span>
            </button>
            <button class="px-field-close" type="button" aria-label="Close field report">×</button>
          </div>
          <div class="px-field-report-body" tabindex="0" role="region" aria-label="Surface observations"></div>
          <div class="px-field-report-foot"><span>Simulated site and yields</span>
            <button class="px-field-route" type="button"><svg aria-hidden="true" viewBox="0 0 24 24"><path d="M4 20 20 4M6 4h14v14"/></svg><span>Walk to ship</span></button></div>
        </div>
      </dialog>
    `;
    host.appendChild(root);

    const style = document.createElement('style');
    style.textContent = `
      .px-mars{position:absolute;inset:0;overflow:hidden;color:#f7eee8;font:500 13px/1.35 -apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif;letter-spacing:.01em;user-select:none;-webkit-user-select:none;pointer-events:none;outline:none;isolation:isolate}
      #expedition .px-field-report .px-site-pin{grid-column:1/-1;display:flex;align-items:center;gap:8px;font:500 13px/1.25 var(--face,system-ui);font-variant-numeric:tabular-nums;color:#eee8ff}
      #expedition .px-site-pin button{display:inline-flex;flex:none;align-items:center;justify-content:center;gap:6px;min-width:44px;min-height:44px;padding:6px 10px;border:1px solid #8874aa;border-radius:15px;background:#28213f;color:#f2edff;font:600 13px/1.2 var(--face,system-ui);cursor:pointer;touch-action:manipulation}
      #expedition .px-site-pin button[hidden]{display:none}
      #expedition .px-site-pin .px-pin-guidance{flex:1;min-width:0;display:grid;grid-template-columns:minmax(0,1fr);align-items:center}
      #expedition .px-site-pin [data-surface-pin-walk]{grid-area:1/1;min-height:44px;padding:4px 1px 20px;line-height:1.1;letter-spacing:0;background:#473368}
      #expedition .px-site-pin [data-surface-pin-walk]:disabled{display:none}
      #expedition .px-site-pin .px-pin-guidance [role=status]{grid-area:1/1;pointer-events:none;position:relative;color:#e6dcf9;font-size:12px;min-width:1px}
      #expedition .px-site-pin [data-surface-pin-walk]:enabled + [role=status]{align-self:end;margin:19px 2px 4px}
      @media(max-width:400px),(max-height:480px) and (min-width:530px) and (max-width:700px){
        #expedition .px-site-pin [data-surface-pin-set][aria-label="Move pin"] span{display:none}
      }
      #expedition .px-site-pin button:focus-visible{outline:2px solid #f3eaff;outline-offset:-4px}
      #expedition .px-site-pin button:active{background:#58447d}
      #expedition .px-site-pin svg{width:18px;height:18px;fill:none;stroke:#dbc4ff;stroke-width:1.8;stroke-linejoin:round;stroke-linecap:round}
      #expedition .px-site-pin [role=status]{flex:1;min-width:0;min-height:1em;text-align:center}
      @media(max-height:480px) and (min-width:530px){
        #expedition .px-field-report #fieldMap .px-route-map{grid-template-areas:"key status status" "plot stats stats" "plot air gauge" "pin note note";row-gap:3px}
        #expedition .px-field-report #fieldMap .px-route-map-plot{height:clamp(78px,24dvh,108px)}
        #expedition .px-field-report #fieldMap .px-site-pin{grid-area:pin;gap:4px;font-size:12px}
        #expedition .px-site-pin button{padding-inline:6px}
      }
      .px-mars *{box-sizing:border-box}
      .px-mars.transit :is(.px-mars-look,.px-mars-reticle,.px-mars-direction,.px-mars-pad,.px-mars-scan,.px-mars-drill,.px-mars-board:disabled){display:none!important}
      .px-mars.walkingHome .px-mars-reticle{display:none}
      #expedition .px-mars.walkingPin .px-mars-quest{display:none!important}
      #expedition .px-mars.transit:not(.orbitRetry) .px-mars-quest,
      #expedition .px-mars.transit:not(.orbitRetry) .px-mars-help{position:absolute;clip-path:inset(50%);pointer-events:none}
      #expedition .px-mars.transit:not(.orbitRetry) .px-mars-foot{justify-content:flex-end}
      #expedition .px-mars.transit .px-mars-eyebrow{display:none}
      #expedition .px-mars.transit:not(.orbitRetry) .px-mars-target-copy{display:none}
      #expedition .px-mars.transit .px-mars-target-name{margin:0 0 6px}
      #expedition .px-mars.transit .px-mars-mission{min-width:0;width:auto}
      #expedition .px-mars.transit .px-mars-mission>strong{margin-top:0}
      #expedition .px-mars.transit .px-mars-target-line{flex-wrap:wrap;gap:4px}
      .px-mars-look{position:absolute;z-index:0;inset:10% 0 29%;pointer-events:auto;touch-action:none;cursor:crosshair}
      .px-mars-head{position:absolute;z-index:2;top:max(16px,env(safe-area-inset-top));left:max(18px,env(safe-area-inset-left));right:max(18px,env(safe-area-inset-right));display:flex;justify-content:space-between;align-items:flex-start;gap:12px;pointer-events:none}
      .px-mars-card{background:linear-gradient(135deg,rgba(19,22,29,.82),rgba(19,19,23,.59));border:1px solid rgba(255,229,206,.18);box-shadow:0 10px 36px rgba(16,7,5,.2);backdrop-filter:blur(12px);-webkit-backdrop-filter:blur(12px)}
      /* Keep the live instruction accessible and the controls stationary.
         During a cut the meter is the only visible task prompt. */
      #expedition .px-mars.cutting .px-mars-mission,
      #expedition .px-mars.cutting .px-mars-help{clip-path:inset(50%);pointer-events:none}
      #expedition .px-mars.cutting .px-mars-readout>.px-mars-eyebrow{display:none}
      /* The fill switches between a gradient and solid gold immediately.
         Switch the label at the same time, including on touch release. */
      #expedition .px-mars .px-mars-action.px-mars-drill{transition-property:border-color}
      #expedition .px-mars .px-mars-drill.is-held:focus-visible{background:var(--gold);color:#281a37}
      .px-mars-mission{min-width:194px;padding:12px 16px 11px;border-radius:5px 13px 13px 13px}
      .px-mars-eyebrow{display:flex;align-items:center;gap:8px;color:#edaa82;font-size:9px;font-weight:750;letter-spacing:.17em}
      .px-mars-signal{display:inline-block;width:7px;height:7px;border-radius:50%;background:#ffb173;box-shadow:0 0 11px #ff935e}
      .px-mars-mission>strong{display:block;margin-top:5px;font-size:18px;line-height:1.1;letter-spacing:.115em;font-weight:720}
      .px-mars-phase{display:block;margin-top:5px;color:#d9c4b8;font-size:9px;letter-spacing:.12em}
      .px-mars-pack{min-width:140px;padding:10px 14px 9px;text-align:right;border-radius:12px 5px 12px 12px}
      .px-mars-pack .px-mars-eyebrow{justify-content:flex-end}
      .px-mars-pack>strong{display:block;margin-top:3px;color:#f0bf8e;font-size:23px;line-height:1.05;font-variant-numeric:tabular-nums;letter-spacing:.045em}
      .px-mars-pack>strong small{color:#f5e8df;font-size:10px;letter-spacing:.09em}
      #expedition .px-mars .px-mars-pack-note{display:block}
      .px-mars-pack-note{margin-top:4px;color:#cbbab0;font-size:9px;letter-spacing:.045em}
      .px-mars-readout{position:absolute;z-index:2;top:50%;left:max(18px,env(safe-area-inset-left));width:230px;padding:13px 15px;border-radius:4px 12px 12px 12px;transform:translateY(-50%);pointer-events:none}
      .px-mars-target-name{display:block;margin:6px 0 9px;font-size:12px;letter-spacing:.1em;color:#f3e4d9}
      .px-mars-target-line{display:flex;justify-content:space-between;color:#e1c9b9;font-size:10px;letter-spacing:.09em}
      .px-mars-aim{color:#ffab71;font-weight:750}
      .px-mars-aim.is-good{color:#a9e1c7}
      .px-mars-meter{height:3px;margin-top:9px;background:#ffffff1c;overflow:hidden}
      .px-mars-meter i{display:block;width:0;height:100%;background:linear-gradient(90deg,#e97c4d,#ffd18e);transition:width .08s linear}
      .px-mars-target-copy{margin:8px 0 0;color:#cdbbb0;font-size:10px;line-height:1.42}
      .px-mars-reticle{position:absolute;z-index:1;left:50%;top:48%;width:34px;height:34px;transform:translate(-50%,-50%);border:1px solid rgba(255,237,222,.68);border-radius:50%;box-shadow:0 0 15px rgba(10,4,2,.24);pointer-events:none}
      .px-mars-reticle:before,.px-mars-reticle:after{content:"";position:absolute;background:#fff0df8c}
      .px-mars-reticle:before{width:49px;height:1px;left:-8px;top:16px}
      .px-mars-reticle:after{height:49px;width:1px;top:-8px;left:16px}
      .px-mars-reticle i{position:absolute;z-index:1;left:13px;top:13px;width:6px;height:6px;border-radius:50%;background:#ef9b6b}
      .px-mars-reticle b{position:absolute;inset:-5px;border:1px solid transparent;border-radius:50%}
      .px-mars-reticle.is-good{border-color:#a9e1c7;box-shadow:0 0 17px #8be4ba63}
      .px-mars-reticle.is-good i{background:#9be5bf}
      .px-mars-direction{position:absolute;z-index:2;right:max(18px,env(safe-area-inset-right));top:50%;display:flex;flex-direction:column;align-items:center;gap:3px;color:#ebd6c9;text-shadow:0 2px 8px #100905;font-size:9px;font-weight:750;letter-spacing:.1em;transform:translateY(-50%);pointer-events:none}
      .px-mars-direction b{width:26px;height:26px;border:1px solid #f3dfd159;border-radius:50%;position:relative}
      .px-mars-direction b:after{content:"";position:absolute;left:10px;top:3px;border-left:3px solid transparent;border-right:3px solid transparent;border-bottom:10px solid #f4b485;transform-origin:3px 10px}
      .px-mars-direction strong{font-size:11px;font-variant-numeric:tabular-nums;color:#f6eee8}
      .px-mars-message{position:absolute;z-index:5;left:50%;top:max(92px,calc(env(safe-area-inset-top) + 78px));max-width:min(78vw,540px);padding:9px 15px;border:1px solid #fff4e131;border-radius:99px;background:#171317d9;color:#ffeadc;text-align:center;box-shadow:0 8px 26px #13080544;opacity:0;transform:translate(-50%,-5px);transition:opacity .18s,transform .18s;pointer-events:none}
      .px-mars-message.is-visible{opacity:1;transform:translate(-50%,0)}
      .px-mars-foot{position:absolute;z-index:4;left:max(18px,env(safe-area-inset-left));right:max(18px,env(safe-area-inset-right));bottom:max(17px,env(safe-area-inset-bottom));display:flex;align-items:flex-end;justify-content:space-between;gap:18px;pointer-events:none}
      .px-mars-help{max-width:350px;padding:10px 13px;border-left:2px solid #ee9d6c;background:linear-gradient(90deg,#191419b8,transparent);color:#ead9cd;text-shadow:0 1px 8px #160c0a;font-size:11px;line-height:1.45}
      .px-mars-actions{display:flex;gap:8px;align-items:stretch;pointer-events:auto}
      .px-mars-action{display:flex;align-items:center;gap:9px;min-height:43px;padding:0 13px;border:1px solid #fff3e02d;border-radius:5px 11px 11px 11px;background:linear-gradient(135deg,#251b1bdc,#15171bdc);color:#f8ece4;font:700 10px/1 -apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif;letter-spacing:.09em;white-space:nowrap;touch-action:none;cursor:pointer;box-shadow:0 6px 22px #0b070759;transition:background .15s,border-color .15s,transform .15s}
      .px-mars-action:hover:not(:disabled),.px-mars-action:focus-visible{border-color:#ffbb8b91;background:#392421ed}
      .px-mars-action:active:not(:disabled){background:#613721ef;border-color:#ffb47e;box-shadow:inset 0 0 0 1px #ffc08f61}
      .px-mars-action:disabled{opacity:.43;cursor:default}
      .px-mars-button-icon{color:#f5ae7f;font-size:17px;font-weight:500}
      .px-mars-action kbd{padding:4px 5px;border-radius:3px;background:#ffffff10;color:#cbbab0;font:700 8px/1 ui-monospace,SFMono-Regular,Menlo,monospace;letter-spacing:.03em}
      .px-mars-drill.is-held{border-color:#ff9b6c;background:linear-gradient(135deg,#633323e8,#2a1819e8);box-shadow:0 0 20px #ec795638}
      .px-mars-pad{display:none}
      @media(max-width:760px){
        .px-mars-head{top:max(10px,env(safe-area-inset-top));left:max(10px,env(safe-area-inset-left));right:max(10px,env(safe-area-inset-right));gap:8px}
        .px-mars-mission{min-width:150px;padding:9px 11px}
        .px-mars-mission>strong{font-size:15px}
        .px-mars-eyebrow{font-size:8px}
        .px-mars-phase{font-size:8px}
        .px-mars-pack{min-width:112px;padding:8px 10px}
        .px-mars-pack>strong{font-size:20px}
        .px-mars-pack-note{font-size:8px}
        .px-mars-readout{top:auto;left:10px;bottom:calc(max(95px,env(safe-area-inset-bottom) + 85px));width:min(190px,47vw);padding:10px 11px;transform:none}
        .px-mars-direction{right:12px;top:auto;bottom:calc(max(112px,env(safe-area-inset-bottom) + 102px))}
        .px-mars-reticle{top:44%;width:29px;height:29px}
        .px-mars-reticle:before{width:43px;left:-8px;top:13px}
        .px-mars-reticle:after{height:43px;top:-8px;left:13px}
        .px-mars-reticle i{left:11px;top:11px}
        .px-mars-foot{left:10px;right:10px;bottom:max(9px,env(safe-area-inset-bottom));display:block}
        .px-mars-help{display:none}
        .px-mars-actions{position:absolute;right:0;bottom:0;display:grid;grid-template-columns:1fr 1fr;gap:5px;width:min(58vw,244px)}
        .px-mars-action{min-height:44px;gap:6px;padding:0 9px;font-size:9px}
        .px-mars-action kbd{display:none}
        .px-mars-button-icon{font-size:15px}
        .px-mars-board{grid-column:1 / 3;max-width:none;white-space:normal;text-align:center;line-height:1.2}
        .px-mars-pad{position:absolute;z-index:5;display:grid;grid-template-columns:repeat(3,43px);grid-template-rows:repeat(2,43px);gap:4px;left:max(9px,env(safe-area-inset-left));bottom:max(10px,env(safe-area-inset-bottom));pointer-events:auto}
        .px-mars-pad button{border:1px solid #f7e9da38;border-radius:10px;background:#17161bd9;color:#ffeadc;font-size:15px;touch-action:none;box-shadow:0 5px 18px #09060969}
        .px-mars-pad button:first-child{grid-column:2;grid-row:1}
        .px-mars-pad button:nth-child(2){grid-column:1;grid-row:2}
        .px-mars-pad button:nth-child(3){grid-column:2;grid-row:2}
        .px-mars-pad button:nth-child(4){grid-column:3;grid-row:2}
        .px-mars-pad button:active{background:#633323e8;border-color:#ffbb8b91}
        .px-mars-look{inset:7% 0 31%;}
        .px-mars-message{top:max(72px,calc(env(safe-area-inset-top) + 65px));font-size:11px}
      }
      @media(max-width:390px){
        .px-mars-readout{width:158px}
        .px-mars-actions{gap:3px}
        .px-mars-action{padding:0 7px}
        .px-mars-pad{grid-template-columns:repeat(3,39px);grid-template-rows:repeat(2,39px)}
      }
    `;
    host.appendChild(style);

    const $ = function (selector) { return root.querySelector(selector); };
    const ui = {
      phase: $('.px-mars-phase'), clay: $('.px-mars-clay'), targetName: $('.px-mars-target-name'),
      questIcon: $('.px-mars-quest-icon'), questTitle: $('.px-mars-quest-title'), questNote: $('.px-mars-quest-note'),
      range: $('.px-mars-range'), aim: $('.px-mars-aim'), meter: $('.px-mars-meter i'),
      readoutLabel: $('.px-mars-readout .px-mars-eyebrow'),
      targetCopy: $('.px-mars-target-copy'), reticle: $('.px-mars-reticle'), direction: $('.px-mars-direction'),
      directionArrow: $('.px-mars-direction b'), directionRange: $('.px-mars-direction strong'),
      message: $('.px-mars-message'), help: $('.px-mars-help'), scan: $('.px-mars-scan'),
      drill: $('.px-mars-drill'), board: $('.px-mars-board'),
      reportButton: $('.px-field-open'), relayButton: $('.px-surface-relay'), oxygen: $('.px-field-oxygen'),
      fieldDialog: $('.px-field-report'), reportBody: $('.px-field-report-body'),
      reportClose: $('.px-field-close')
    };

    const scene = new T.Scene();
    scene.background = new T.Color(coreVisual?coreVisual.skyTop:0x986b5d);
    // Keep the outer ridge visible in a surface view. The approach
    // resumes its original extinction distance before the 24 m handoff.
    const groundVisibility=coreWorld&&coreVisual.atmosphere>0
      ?Math.max(150,Math.min(280,190-22*coreVisual.atmosphere)):209;
    scene.fog = new T.Fog(coreVisual?coreVisual.fog:isCinder ? 0x968b7b : 0xd5a786, 21, groundVisibility);
    const camera = new T.PerspectiveCamera(58, 1, 0.06, 310);
    const geometries = new Set();
    const materials = new Set();
    const textures = new Set();
    const listeners = [];
    const keys = new Set();
    const heldButtons = new Map();
    let disposed = false;
    let leaving = false;
    let phase = ['surface','ascent','abort','egress'].includes(field.phase) ? field.phase : 'descent';
    let phaseTime = 0;
    let descentSaved = phase === 'surface';
    let descentRetry = 0;
    const touchdownFailure='Touchdown save failed. Retrying. You can still abort.';
    let orbitRetry = false;
    const entry=3.23, approachEnd=entry+2.4, touchdown=approachEnd+3.6;
    let abortStart=Number.isFinite(field.abortAt)?clamp(field.abortAt,0,touchdown):entry;
    let clock=0, lift=0, altitudeLabel='', rampWalk=null;
    const boardEye=new T.Vector3(), boardOffset=new T.Vector3();
    const groundEye=new T.Vector3(), egressAim=new T.Vector3();
    let scanTime = 0;
    let scanActive = false;
    let drillActive = false;
    let drillOwner = null;
    const contactSeconds = 1.28;
    let drillTime = 0;
    // Input can reset before the first terrain strip is built during descent.
    // Temporary wear follows seated contact. Only a saved cut changes the mesh.
    const coreStrike = new T.Vector4(0, 0, 0, 0);
    let dustTime = 0;
    let supportShift = 0, armSwing = 0, stepRise = 0;
    // Carry motion through a reversal. The wrist follows the elbow and
    // neither needs its own animation clock or a second skeleton.
    let freeArm=0,elbowFollow=0,wristFollow=0,settlingKnees=0,weightRoll=0;
    let pelvisYaw = 0, pelvisPitch = 0;
    let walkWeight = 0;
    let walkForward = 0;
    let walkRight = 0;
    let walkWorldX = 0;
    let walkWorldZ = -1;
    let drillPoseWeight = 0;
    let scanPoseWeight = 0;
    let drillDeployWeight = 0;
    let poseYawSample = 0;
    let poseYawReady = false;
    let torsoPoseYaw = 0;
    let helmetPoseYaw = 0;
    let helmetPosePitch = 0;
    let turnLoad = 0;
    let messageTime = 0;
    let checkpointTime = 0;
    let savedPoseKey = null;
    let checkpointX = Number(field.x) || 0;
    let checkpointZ = Number(field.z) || 0;
    let checkpointYaw = Number(field.yaw) || 0;
    let viewPitch = joveSite ? -.25 : .16;
    let lastPointer = null;
    // A guided walk is only an input source. Never resume it from a save.
    let courseMapOpen=false, pendingFlight=null, relayOpen=false;
    let shipWalk = null, boardPress = null, boardKey = null;
    let sunline = null;
    let lastWalkStart = -1;
    const cargoLabel=resource.toUpperCase();
    const capitalResource=resource[0].toUpperCase()+resource.slice(1);
    const worldLabel=world.toUpperCase();
    let clay = clamp(Math.floor(Number(field[resource]) || 0), 0, 3);
    // Capacity is shared. Only this world's core completes its collection step.
    let localCargo = coreWorld ? !!field.coreSources?.includes(body) : clay > 0;
    let mined = clamp(Math.floor(Number(startingMined) || 0), 0, siteDeposit.total);
    let scanned = !!startingScanned;
    const savedOxygen = field.oxygen === undefined || field.oxygen === null || field.oxygen === ''
      ? NaN : Number(field.oxygen);
    let oxygen = Number.isFinite(savedOxygen) ? clamp(savedOxygen, 0, 100) : 100;
    let oxygenDisplay = -1;
    // The descent HUD can draw before the staged suit meshes exist.
    let showSuitAir=null;
    let oxygenReserveActive = oxygen <= 10;
    let oxygenReturnStarted = false;
    let questCode = 0, questClay = -1, questMined = -1, questFlight = null;
    const player = {
      x: clamp(Number(field.x) || 0, -48, 48),
      z: clamp(Number(field.z) || 0, -48, 48),
      yaw: Number.isFinite(Number(field.yaw)) ? Number(field.yaw) : 0
    };

    const deposit = siteDeposit;
    const defaultSiteYaw = remote || isCinder ? Math.atan2(deposit.x, -deposit.z) : 0.72;
    const shipAt = { x: -3.1, z: 1.62 };
    const random = seeded(remote?requestedSite.seed:760412);
    let basin=null, approachRequest=null, mappedFor=0, basinPreparation=0;
    const facingDepositState = { angle: 0, dot: 0, distance: 0 };
    // A free walk keeps the scanner available without a permanent waypoint.
    let locating = false;
    const scanLabel = ui.scan.querySelector('span:nth-child(2)');
    const drillLabel = ui.drill.querySelector('span:nth-child(2)');
    const boardLabel = ui.board.querySelector('span:nth-child(2)');
    const boardIcon = ui.board.querySelector('.px-mars-button-icon');
    boardIcon.setAttribute('aria-hidden', 'true');
    // Sun, direct illumination and projected shadows use one direction.
    const solar = new T.Vector3(24, 32, -14).normalize();

    let assembled=false, buildFailed=false, landingWork=null;
    const split=phase==='descent' && !!options.approach;
    const handle={frame,dispose,resetInput};
    ui.scan.addEventListener('click', beginScan);
    ui.board.addEventListener('click', useBoardButton);
    // Do not turn a held Stop press into a launch if we arrive before release.
    addListener(ui.board, 'pointerdown', () => { boardPress = boardAction(); });
    addListener(ui.board, 'keydown', event => {
      if (event.code === 'Space' && !event.repeat) boardKey = boardAction();
      if (event.code === 'Enter') boardKey = null;
    });
    addListener(ui.board, 'blur', () => { boardKey = null; });
    ui.drill.addEventListener('pointerdown', function (event) {
      if (event.button !== undefined && event.button !== 0) return;
      event.preventDefault();
      if (drillActive) return;
      if (ui.drill.setPointerCapture) ui.drill.setPointerCapture(event.pointerId);
      beginDrill(event.pointerId);
    });
    function drillPointerEnd(event) {
      if (event.pointerId !== drillOwner) return;
      if (ui.drill.hasPointerCapture && ui.drill.hasPointerCapture(event.pointerId)) ui.drill.releasePointerCapture(event.pointerId);
      stopDrill();
    }
    ui.drill.addEventListener('pointerup', drillPointerEnd);
    ui.drill.addEventListener('pointercancel', drillPointerEnd);
    ui.drill.addEventListener('lostpointercapture', drillPointerEnd);
    ui.drill.addEventListener('blur', stopDrill);

    function addListener(target, name, callback, capture) {
      target.addEventListener(name, callback, capture || false);
      listeners.push([target, name, callback, capture || false]);
    }
    addListener(ui.reportButton, 'click', openFieldReport);
    addListener(ui.reportClose, 'click', closeFieldReport);
    const reportView = $('.px-field-view');
    function setReportView(showRoute) {
      const summary = ui.reportBody.querySelector('.siteReport');
      const map = ui.reportBody.querySelector('#fieldMap');
      reportView.hidden = !(summary && map);
      if (reportView.hidden) showRoute = false;
      if (summary) { summary.hidden = showRoute; delete summary.dataset.relayView; summary.querySelector('.relayTask')?.remove(); }
      if (map) map.hidden = !showRoute;
      reportView.setAttribute('aria-pressed', String(showRoute));
      reportView.querySelector('span').textContent = showRoute ? 'Report' : 'Route';
      ui.fieldDialog.querySelector('h2').textContent = showRoute ? 'Ship route' : 'Field report';
      ui.reportBody.setAttribute('aria-label', showRoute ? 'Return to ship' : 'Surface observations');
      ui.reportBody.scrollTop = 0;
    }
    addListener(reportView, 'click', function () {
      setReportView(reportView.getAttribute('aria-pressed') !== 'true');
    });
    const reportRoute = $('.px-field-route');
    addListener(reportRoute, 'click', function () {
      if (!ui.fieldDialog.open || disposed || leaving || phase !== 'surface') return;
      closeFieldReport();
      // Switching from a pin to the ship never starts a launch at the ramp.
      if (shipWalk?.pin) cancelShipWalk();
      // Resume a paused walk, or start one. Boarding always needs a separate action.
      if (!shipWalk && distanceToShip() > 2.9) useBoardButton();
    });
    addListener(ui.fieldDialog, 'cancel', event => event.stopPropagation());
    addListener(ui.fieldDialog, 'close', function () {
      // Opening the report already released the inputs. This event is queued
      // and can arrive after the player has started a new movement.
      if (!disposed && phase === 'surface' && !ui.fieldDialog.open &&
          (document.activeElement === document.body || document.activeElement === root ||
           ui.fieldDialog.contains(document.activeElement))) ui.reportButton.focus({ preventScroll: true });
    });
    const lookPad = $('.px-mars-look');
    addListener(lookPad, 'pointerdown', function (event) {
      if (phase !== 'surface' || (event.button !== undefined && event.button !== 0)) return;
      cancelShipWalk();
      lastPointer = { id: event.pointerId, x: event.clientX, y: event.clientY };
      if (lookPad.setPointerCapture) lookPad.setPointerCapture(event.pointerId);
      root.focus({ preventScroll: true });
      event.preventDefault();
    });
    addListener(lookPad, 'pointermove', function (event) {
      if (!lastPointer || lastPointer.id !== event.pointerId) return;
      const dx = event.clientX - lastPointer.x;
      const dy = event.clientY - lastPointer.y;
      const sensitivity = (mobile ? 0.0052 : 0.0042) * (options.lookSpeed || 1);
      player.yaw = wrapAngle(player.yaw + dx * sensitivity);
      viewPitch = clamp(viewPitch + dy * sensitivity, joveSite ? -.65 : -.08, 0.7);
      lastPointer.x = event.clientX;
      lastPointer.y = event.clientY;
    });
    function stopLook(event) {
      if (!lastPointer || (event && lastPointer.id !== event.pointerId)) return;
      if (event && lookPad.hasPointerCapture && lookPad.hasPointerCapture(event.pointerId)) lookPad.releasePointerCapture(event.pointerId);
      lastPointer = null;
    }
    addListener(lookPad, 'pointerup', stopLook);
    addListener(lookPad, 'pointercancel', stopLook);
    addListener(lookPad, 'lostpointercapture', stopLook);

    root.querySelectorAll('[data-mars-hold]').forEach(function (button) {
      const action = button.dataset.marsHold;
      addListener(button, 'pointerdown', function (event) {
        event.preventDefault();
        if (phase !== 'surface') return;
        cancelShipWalk();
        if (button.setPointerCapture) button.setPointerCapture(event.pointerId);
        heldButtons.set(event.pointerId, action);
        root.focus({ preventScroll: true });
      });
      const release = function (event) {
        heldButtons.delete(event.pointerId);
        if (button.hasPointerCapture && button.hasPointerCapture(event.pointerId)) button.releasePointerCapture(event.pointerId);
      };
      addListener(button, 'keydown', function (event) {
        if (event.altKey || event.ctrlKey || event.metaKey || (event.code !== 'Space' && event.code !== 'Enter')) return;
        event.preventDefault();
        if (event.repeat || phase !== 'surface') return;
        cancelShipWalk();
        heldButtons.set(button, action);
      });
      addListener(button, 'keyup', function (event) {
        if (event.code === 'Space' || event.code === 'Enter') heldButtons.delete(button);
      });
      addListener(button, 'blur', function () { heldButtons.delete(button); });
      addListener(button, 'pointerup', release);
      addListener(button, 'pointercancel', release);
      addListener(button, 'lostpointercapture', release);
    });

    const movementKeys = new Set(['KeyW', 'KeyA', 'KeyS', 'KeyD', 'ArrowUp', 'ArrowDown', 'ArrowLeft', 'ArrowRight', 'KeyQ', 'KeyE']);
    addListener(window, 'keydown', function (event) {
      if (sunline?.tuning() || event.target?.closest?.('.sunRoute')) {
        if(sunline?.tuning() || event.code==='Space' || event.code==='Enter')return;
      }
      if (courseMapOpen || relayOpen || ui.fieldDialog.open) {
        event.stopImmediatePropagation();
        if (event.repeat && (event.code === 'Space' || event.code === 'Enter')) event.preventDefault();
        // Allow native keyboard scrolling inside the report. Field controls stay suspended.
        return;
      }
      if (disposed || leaving || event.metaKey || event.ctrlKey || event.altKey) return;
      const target = event.target;
      if (target && /INPUT|TEXTAREA|SELECT/.test(target.tagName || '')) return;
      if (event.code === 'KeyJ' && phase === 'surface') {
        event.preventDefault();
        if (!event.repeat) runRelayAction('quests');
        return;
      }
      if(event.code==='KeyM'&&phase==='surface'){
        event.preventDefault()
        if(!event.repeat)ui.direction.querySelector('.outpost')?.click()
        return
      }
      if(event.code==='KeyV'&&phase==='surface'){
        event.preventDefault()
        if(!event.repeat&&!ui.relayButton.disabled)ui.relayButton.click()
        return
      }
      if((event.target===ui.relayButton||event.target?.classList?.contains('outpost'))&&(event.code==='Enter'||event.code==='Space'))return
      if (event.code === 'KeyR' && phase === 'surface') {
        event.preventDefault();
        if (!event.repeat) openFieldReport();
        return;
      }
      if (shipWalk && (event.code === 'Escape' || event.code === 'Tab')) {
        cancelShipWalk();
        if (event.code === 'Escape') { event.preventDefault(); return; }
      }
      if (event.code === 'Tab') {
        keys.clear();
        heldButtons.clear();
        stopDrill();
        return;
      }
      if (event.repeat && (event.code === 'Enter' || event.code === 'Space')) {
        event.preventDefault();
        return;
      }
      if (event.code === 'Escape' && phase === 'descent') {
        event.preventDefault();
        beginAbort();
        return;
      }
      if (event.code === 'KeyF') {
        event.preventDefault();
        if (!event.repeat) beginScan();
        return;
      }
      if (event.code === 'Enter') {
        // Focused buttons keep their native action. Enter on the scene root
        // remains a shortcut for returning to the ship.
        if (target === ui.drill) {
          event.preventDefault();
          if (!event.repeat) beginDrill(event.code);
          return;
        }
        if (target?.closest?.('button')) return;
        event.preventDefault();
        if (!event.repeat) useBoardButton();
        return;
      }
      if (event.code === 'Space') {
        // Only the drill button uses Space as a hold. Other buttons keep their
        // normal keyboard activation and cannot start mining by mistake.
        const button = target && typeof target.closest === 'function' ? target.closest('button') : null;
        if (button && button !== ui.drill) return;
        event.preventDefault();
        if (!event.repeat) beginDrill(event.code);
        return;
      }
      if (movementKeys.has(event.code)) {
        event.preventDefault();
        if (phase === 'surface') {
          cancelShipWalk();
          if (target === ui.scan) root.focus({ preventScroll: true });
          keys.add(event.code);
        }
      }
    }, true);
    addListener(window, 'keyup', function (event) {
      if (courseMapOpen || relayOpen || ui.fieldDialog.open) {
        event.stopImmediatePropagation();
        return;
      }
      keys.delete(event.code);
      if (event.code === drillOwner) stopDrill();
    }, true);
    addListener(window, 'blur', releaseAll);
    addListener(window, 'pagehide', releaseAll);
    // Rotation releases held controls without cancelling a planned return.
    addListener(window, 'orientationchange', () => releaseAll(true));
    addListener(document, 'visibilitychange', function () { if (document.hidden) releaseAll(); });

    if(split){
      updateHud(0);
      yield {
        ...handle, inbound:()=>phase==='descent',
        failed(error){
          console.error(error);
          buildFailed=true;
          showMessage('Cannot load the ground. Returning to orbit.');
          beginAbort();
        }
      };
    }


    function seeded(seed) {
      let value = (seed + siteSeedSalt) >>> 0;
      return function () {
        value = (Math.imul(value, 1664525) + 1013904223) >>> 0;
        return value / 4294967296;
      };
    }

    // Smooth, repeatable multi-scale color variation for dust and rock strata.
    function geologyNoise(x, z, scale, seed) {
      const fx = x * scale, fz = z * scale;
      const ix = Math.floor(fx), iz = Math.floor(fz);
      const tx0 = fx - ix, tz0 = fz - iz;
      const tx = tx0 * tx0 * (3 - 2 * tx0);
      const tz = tz0 * tz0 * (3 - 2 * tz0);
      function hash(hx, hz) {
        let n = (Math.imul(hx, 374761393) + Math.imul(hz, 668265263) + Math.imul((seed + siteSeedSalt) | 0, 1442695041)) | 0;
        n = Math.imul(n ^ (n >>> 13), 1274126177);
        return ((n ^ (n >>> 16)) >>> 0) / 2147483647.5 - 1;
      }
      const a = hash(ix, iz), b = hash(ix + 1, iz);
      const c = hash(ix, iz + 1), d = hash(ix + 1, iz + 1);
      const ab = a + (b - a) * tx, cd = c + (d - c) * tx;
      return ab + (cd - ab) * tz;
    }

    function geometry(value) { geometries.add(value); return value; }
    function material(value) { materials.add(value); return value; }
    function texture(value) { textures.add(value); return value; }
    function group(parent, x, y, z) {
      const item = new T.Group();
      if (parent) parent.add(item);
      if (x !== undefined) item.position.set(x, y || 0, z || 0);
      return item;
    }
    function mesh(parent, geo, mat, x, y, z) {
      const item = new T.Mesh(geometry(geo), mat);
      if (parent) parent.add(item);
      if (x !== undefined) item.position.set(x, y || 0, z || 0);
      return item;
    }
    const boxGeo = geometry(new T.BoxGeometry(1, 1, 1));
    const sphereGeo = geometry(new T.SphereGeometry(1, 20, 14));
    const lowSphereGeo = geometry(new T.IcosahedronGeometry(1, 1));
    const cylGeo = geometry(new T.CylinderGeometry(0.5, 0.5, 1, 14, 1));
    const darkGeo = geometry(new T.IcosahedronGeometry(1, 0));
    const planeGeo = geometry(new T.PlaneGeometry(1, 1));
    const unitMat = material(new T.MeshStandardMaterial({ color: 0xffffff, roughness: 0.84 }));
    const palette = {
      soil: material(new T.MeshStandardMaterial({ color: 0x92705e, vertexColors: true, roughness: 0.98, flatShading: true })),
      redRock: material(new T.MeshStandardMaterial({ color: 0x76564a, vertexColors: true, roughness: 0.98, flatShading: true })),
      darkRock: material(new T.MeshStandardMaterial({ color: 0x4b4e4c, vertexColors: true, roughness: 0.97, flatShading: true })),
      basalt: material(new T.MeshStandardMaterial({ color: 0x625c56, vertexColors: true, roughness: 0.95, flatShading: true })),
      seam: material(new T.MeshStandardMaterial({ color: coreVisual?coreVisual.seam:isCinder ? 0xd39843 : 0xf3a260, roughness: 0.44, metalness: 0.12, emissive: coreVisual?0:isCinder ? 0x291606 : 0x6c2b0e, emissiveIntensity: coreVisual?0:isCinder ? 0.08 : 0.2 })),
      suit: material(new T.MeshStandardMaterial({ color: 0xe8e1d6, roughness: 0.72, metalness: 0.08 })),
      suitLight: material(new T.MeshStandardMaterial({ color: 0xf9f4e9, roughness: 0.55, metalness: 0.09 })),
      undersuit: material(new T.MeshStandardMaterial({ color: 0x293139, roughness: 0.82 })),
      suitOrange: material(new T.MeshStandardMaterial({ color: 0xe97945, roughness: 0.52, metalness: 0.16 })),
      visor: material(new T.MeshStandardMaterial({ color: 0x704735, roughness: 0.17, metalness: 0.78, emissive: 0x2c1208, emissiveIntensity: 0.3 })),
      ship: material(new T.MeshStandardMaterial({ color: 0xc8c1b4, roughness: 0.68, metalness: 0.12 })),
      shipLight: material(new T.MeshStandardMaterial({ color: 0xe8e5dd, roughness: 0.65, metalness: 0.1 })),
      shipDark: material(new T.MeshStandardMaterial({ color: 0x30363a, roughness: 0.55, metalness: 0.34 })),
      copper: material(new T.MeshStandardMaterial({ color: 0xc77750, roughness: 0.46, metalness: 0.46 })),
      glass: material(new T.MeshStandardMaterial({ color: 0x294854, roughness: 0.16, metalness: 0.65, emissive: 0x143340, emissiveIntensity: 0.55 })),
      cyan: material(new T.MeshStandardMaterial({ color: 0x72dcca, roughness: 0.3, metalness: 0.22, emissive: 0x3dbfa5, emissiveIntensity: 0.75 })),
      dark: material(new T.MeshStandardMaterial({ color: 0x17191d, roughness: 0.83 })),
      crate: material(new T.MeshStandardMaterial({ color: 0x5b5048, roughness: 0.88 })),
      clay: material(new T.MeshStandardMaterial({ color: isCinder ? 0xc18a3f : 0xc77750, roughness: 0.55, metalness: 0.12, emissive: isCinder ? 0x291a08 : 0x54220e, emissiveIntensity: isCinder ? 0.08 : 0.24 })),
      shadow: null
    };

    if(remote){
      const shades=coreWorld?coreVisual.shades:icy?[0xb6dcf0,0x829fae,0xa0bac4,0xd4e9ee]:[0x656469,0x46474b,0x515359,0x777579];
      [palette.redRock,palette.darkRock,palette.basalt,palette.soil].forEach((m,i)=>m.color.setHex(shades[i]));
      palette.clay.color.setHex(coreWorld?coreVisual.seam:icy?0x86d6f5:0x525863);
      palette.clay.emissive.setHex(0x000000);
      scene.fog.color.setHex(coreVisual?coreVisual.fog:icy?0x94afc0:0x272932);
      scene.fog.near=coreWorld&&coreVisual.atmosphere>0?55+20*coreVisual.atmosphere:145;
      scene.fog.far=coreWorld&&coreVisual.atmosphere>0?groundVisibility:245;
    }
    // Gale Crater, HiRISE DTEEC_001488_1750_001752_1750_U02.
    // NASA/JPL-Caltech/UArizona. Reproduce with _dev/extract-gale.py.
    // 121 x 57 relative heights, little-endian signed centimetres.
    const galeBytes=remote?'':atob('RwbsBZMFNwXTBG0EBASlA1cDAwOYAkkCHQLoAakBZQEqAfoA0gCvAJ8AqQDGAOgAAgEPARUBFAEkATIBNgE4ATIBLAEgAREB/QDpANwAzgDCALcApwCJAGsAUgBBACcA+//I/6j/mP+K/4H/f/97/3X/cP9l/1r/U/9G/yv/Dv/3/u3+6P7k/t3+1P7I/rv+tP6w/rL+wf7a/vf+I/9d/6n/BQBfAJkAvQDQANwA9gAaAT0BXAF3AYwBoAG7AesBJQJTAngCmwK2AsUC0wL2Ah8DSANvA5sD0gMjBJYEBgVQBXsFlwWyBdAF/gU7BpUGfAclBtEFfgUnBcUEYgT9A58DUQMCA6kCXgIkAuYBoAFcASIB9ADSAMAAvwDSAPEAFQEuATIBPQE6AUABQgFAAUIBPwE2ASkBGgEJAfcA5QDYAM0AwQCrAIoAaQBNADgAHAD1/8b/nf+E/3j/bv90/3v/ff94/27/Zf9g/1j/Qv8m/xT/C/8F//3+8/7m/tj+zP7F/sf+0P7m/gX/Kv9Z/5b/4/84AIEAqQC+AM0A4AAAASQBSQFsAYkBoQG/AeUBGQJPAnsCmwK2AswC3gL1AhoDRANqA4sDtgPzA0cEtQQbBV4FhwWmBccF7AUdBmgGwQaGBwYGtwVoBRUFuARRBO4DlgNNAwADrwJsAiwC3wGQAUYBDQHnANAAzgDZAPUAGwE9AVYBXgFcAVsBWwFXAVIBUwFQAUQBNAEiAREBAgHxAN8A0gDEAKwAiABmAEYAJQAHAOX/vv+Y/3r/aP9f/2H/bf97/4D/ef9s/2f/Yf9Q/z//Mv8l/xz/D/8B//X+6/7i/tj+1/7p/gb/KP9U/43/yP8OAGEAoACzALwAxgDfAAUBKgFNAXIBkgGvAdQBAgI4AnICowLFAt0C7QL/AhwDQANiA4EDoAPPAxgEbwTWBC8FbAWVBbkF4wUQBkUGjgbuBrMH+AWjBVoFBQWqBEAE5gOJA0kDAQOeAmwCIwLMAX4BNAH+AOAAygDaAO0ADQE7AVkBcQF1AXYBdAF0AXEBawFvAWkBWAFCAS0BGwEOAf8A6wDWAMQAsACMAG4ASwAfAP7/4P/C/6H/hf9z/2T/XP9q/3v/hf+F/2//af9o/1b/Qv83/yj/If8V/wf/Af/8/vX+8P7y/g7/LP9K/3H/sv/t/y8AjQCyAMEAwgDEANkAAAEgAUMBawGXAbgB5gEWAk8CkgLKAu4CBgMVAyEDOANcA3sDmQO1A+UDOQSKBO4EQwWCBakFyQX6BSkGaQa3BhoH6Qf2BaQFYQUIBaMEOQTkA40DSwMEA5wCagIJAqEBXAElAQUB9gDuAAwBNgFUAXkBjAGPAZQBlgGIAYkBjgGVAZABhAFwAVcBPgEqARYBBwH4AN0AvQCrAJQAfQBYADEABADk/9L/0v/U/8T/s/+o/6f/p/+m/6D/j/91/2b/Xv9S/0X/Of8o/xr/EP8N/xD/F/8k/zv/VP9p/3r/nf/X/x8AbgCvANMA2ADKAMQA0gDgAOwAGQFNAZQB1gESAj8CdwK7AvMCIAM3A0QDTwNaA3IDjwOsA8MD8QNKBKkECQVSBY4FtAXZBQ8GTwauBhMHiwcMCO4FoQVSBfwEnQQ9BOMDkwNJA/0CrgJeAgACnQFWASwBFQELAREBLwFSAXMBjQGfAagBrAGoAaABmgGcAZwBlwGKAXcBXgFFAS4BGQEHAfMA2wDCAKkAkQBzAFEAKgAEAOb/2P/X/9b/zv/C/7v/uv+6/7f/rf+a/4T/c/9n/1z/Uf9E/zj/Lv8q/yz/NP9A/1D/Zf97/5D/pv/H//r/OgB8ALIA0gDYANAAzgDXAOcAAwEwAWcBrAHzATACZwKiAt4CEgM3A00DWgNlA3MDigOnA8QD5AMYBGQEvwQWBWAFmQXGBfYFLwZ5BtAGNAemBywI7AWaBUYF7gSUBD0E6AOTA0YD9gKiAlAC9gGOAU4BMwEqASwBOAFdAX8BlwGqAbkBwwHIAcQBtgGqAakBqAGgAZEBfgFjAUcBMQEbAQYB7wDWALwAoQCHAGkAQgAbAPb/3v/X/9n/2v/V/83/x//H/8r/yP+9/6b/jf98/3L/af9e/1b/S/9H/0v/VP9i/2//gP+U/6T/s//I/+n/FABLAIYAtgDRANgA0gDTANwA8wAaAUoBfwHGARECVAKRAs4CCwM7A1YDZQNwA3kDhQOcA7sD3QMABDUEfgTWBC4FdQWsBd0FEAZMBpYG6wZPB70HZAjzBZAFMgXcBIYEOwTxA5cDQAPsApMCPQLjAYcBTwFBAUcBWwF1AZkBtQHAAcsB2AHhAeYB4wHTAb8BtwG1AasBnQGIAWQBQwEvAR4BCQHuANIAtgCUAHYAWQAuAAAA2P/L/8//1v/W/9P/z//K/8f/yv/T/9D/u/+d/4b/fv95/3L/bP9n/2r/cv+E/5T/ov+v/8H/yv/O/9//AQAmAFAAgwCwAMkA0ADNANYA5wAEATQBagGeAeUBMAJ2ArwCAAM8A2gDewN/A4UDjgOXA6wDzQPxAxwEVQSaBO4ERQWMBcIF9wUsBmUGqQb6BnEH1QegCPYFgQUdBcsEfQQzBO0DmAM4A90ChAIpAtABhwFfAVYBagGLAasByQHeAeUB7QH7AQQCBgL8Ae0B4AHVAcgBtwGsAY8BcwFKATIBIQELAfIA1AC0AJMAcABOACYA7P/W/87/z//S/87/x//B/7r/t/+7/8z/3P/X/7//p/+Y/4r/gf9+/4P/jf+Y/6T/sP+7/8n/2f/j/+r/+f8YADQAVQCAAKsAyADSANIA5QACASQBVAGHAb4BCAJVAqIC6wIqA18DhQOYA58DowOrA7QDxgPiAwgEOwR4BLcEAgVaBaEF2gUTBk0GhQbBBhoHnAcPCMoI+QWMBSIFyAR2BCcE4AOMAyQDxwJuAhcCzwGSAW4BbAGMAbUB1wHwAQACBQIKAhUCHQIZAg0C+wHuAecB1gG6AaIBlQF5AVcBPgEqAQ8B8QDQAK4AjwBsAEUAHwACAPj/8//u/+r/4v/T/8P/tf+w/7H/wP/X/9r/zf+8/6b/kf+I/4//nf+o/7P/vf/J/9T/3v/q//P//P8NACYAPABYAH0AowDDANQA4AD6ABwBRAFxAZ8B4gErAnwCywINA0MDcQOVA64DvQPEA8kDzgPaA/QDHARQBI0EywQOBWQFtQXyBSsGaQaoBukGTwfMBzcI7wj6BaMFOwXWBHcEGQTGA2oDBwOtAlQCBgLKAZ0BhAGQAbIB2QH2ARICIQIiAiMCKgItAigCGwIOAv8B6wHWAb0BowGNAXcBXQFEATABHQH+ANgArwCOAGgAPwAaAAUAAwALABIAEwAQAPj/3v/M/8T/w//F/9D/2P/R/8L/rv+d/5z/qv+z/7f/vP/E/8//2v/k/+z/8v/6/wkAIQA4AFQAdwCZALQAygDhAAMBMgFoAaAB1gERAlYCoQLnAh8DTgN5A50DvQPWA+ID5APmA/EDBwQqBF4EnQTiBCUFdAXCBQQGQAaFBs4GFQd9B/EHZwgdCeoFmQVABeIEdAQEBKgDSAPvApwCRwL+AcMBpAGkAb8B4gEAAhcCLQI6AjoCOgI/Aj0CMwImAhwCDALrAdQBxAGxAZkBgAFnAUsBMgEhAQcB3wCsAIUAWQAxABAA+f/3//v/DAAbACgAIQAKAPf/7f/p/+D/2f/a/9X/y//B/7b/tP+7/8D/vv/A/8f/0P/X/+L/6//x//X//f8TACwATgBxAJIArQDMAPAAHAFQAYwB0gERAkYChALEAv8CKwNRA3sDoQPGA+UD9gP6A/wDBwQZBDgEbgS1BPwEPAWGBc8FEwZQBpoG6wY5B6gHHgiiCF8J0gWCBS0F2gRtBPUDkwM2A+QClQJDAvsByAGyAcMB6AELAigCPQJMAlQCUwJSAk8CSQJAAjUCJgIPAvUB4gHQAbgBoQGJAW4BSgEqARcBCAHeAKsAewBIAB4ABQD5/+//9P8AAAwAHgAmAB8AFAARABEABwDz/+f/3//W/8z/w/+//77/u/+4/77/yv/V/9v/4P/p/+7/7//w/wQAJgBUAIAAogDAAOcAFAFAAXEBqAHoASQCYAKjAuICEgM2A1sDgQOnA8kD5gP6AwIEBQQSBCYESgSEBM8EFAVQBZIF2gUgBmEGpAb/BmcH1gdbCOkIfQm3BWoFFQXFBGEE8AOEAykD3wKUAkUCAgLhAdgB8AEUAjICTwJkAnMCdQJ0AnECZwJZAk8CQwIsAhMCAgLxAdYBvAGlAYwBbwFDARwBCwH/AOgAtgCBAFEALAAbABIACwAEAAMAAgAFAA8AIQAiAB4AHAATAAQA+//0/+j/2f/M/8T/v/+6/7j/wf/N/9v/3//e/+H/5P/h/+X/AwAqAFsAjgC8AOMADgE9AWwBmAHEAfwBNgJzAroC+QInA0wDbgOOA60DywPnA/oDAQQGBBwEOARkBKAE5AQnBWQFoAXhBSoGbAa1BiUHmgcMCJYIEgmeCaQFUwX8BKgERATgA3kDIwPcApMCRQIJAvUBAwIjAkECVgJtAocCkgKQAooChAJ9Am4CXgJNAjACGwILAvgB2gG+AaMBigFvAUcBIAEIAfgA4AC1AIQAXgBKAD8ALgAfABgAFgAPAAUAAQAYACMAIgAdABQACQADAPv/7P/b/87/w/+8/7r/vf/E/9D/3f/e/9r/1v/T/9H/4f8JADUAZwCeANEA/QAvAWUBmAG+AeUBFwJPAocCxwIJAzsDXwN9A5oDugPZA/EDAQQHBBQELwRPBIIEwQQABTcFcgWtBe0FOgaABskGTQfDByYIuwg/CcYJkgVEBegEiwQnBMcDcwMhA9YCkAJGAhACCQIsAlYCcgKFApgCrAKwAqoCoQKXAo8CewJmAlUCSQI1AhoC/QHeAb4BnQGDAW8BTwExARUB9wDSAKoAhwBoAFMASQA3ACMAJAAvADAAJAAVABEAFAAXABgAFAAKAAAA8f/e/8//zP/K/73/uv/F/83/1v/X/9T/zf/E/73/w//g/xIARQB+ALoA8QAjAVUBkAHBAeUBCwI4AnACpALaAhUDSQNqA4UDpwPLA+gD/gMNBBkEKgRCBGYEmATSBA4FRgWBBb4FBQZaBqgG9QZwB9wHQgj8CHIJEAp9BTcF1ARtBBMEvQNvAyAD2QKaAlgCLQIzAl0ChQKbAq0CwQLOAssCwgK4AqgClwKEAm4CYgJbAkYCIgIBAuQBxAGiAYMBbQFMAS8BFQH0AMgAoQCEAF8AQwAzACcAGQAeAC4AMwAsACEAEQAIAAgACwAJAAMA9v/i/9D/xv/L/8v/v/+1/8H/zv/U/87/yf+//7L/r//D/+v/IwBeAKIA4wAkAWEBjwG6AeYBDQI1Al4CkALEAvcCLgNeA30DkwOyA9YD9wMPBCEEMQQ+BFAEcgSlBN4EFwVVBZkF1gUdBm4GxgYbB4cH6gdeCDoJuQkyClUFDgW0BFUEBASxA2UDHQPkArACewJcAnAClgKzAsUC0wLfAuMC3QLPAr0CsAKiAo8CfgJyAmgCVQIzAg0C6gHLAagBhAFlAUABHgECAeYAwwCeAH0AUgAvABwAFQARABAAGgAjACQAHwAOAAUA/v8CAP3/8//l/9P/w/++/7z/uv+x/6z/uP/H/8v/xv++/7H/qP+y/9X/BwBGAJMA4AAoAWoBqAHPAe8BEgI+AmsClQLDAvMCIwNOA3MDkAOqA8cD6AMKBCMEMgRDBFQEagSHBLYE8AQoBWEFpQXvBToGiQbhBj4HpQcjCK4IXAnqCVAKOwXzBJoEQgTzA6EDVQMXA+MCtwKVApYCsALNAtoC5wL0AvoC9wLrAtgCwQKyAqkCnAKFAnMCYwJSAjsCFQLqAccBpwGDAV0BNAESAfUA1QCzAJUAeABPACsAFAAMAA4ADQANABMAHQAgABIABgADAAYA///u/93/y/+9/7f/tf+y/7D/sv+8/8j/yf++/6//ov+n/8b/+P8xAHUA0gApAXIBrgHXAfcBGQJBAm8CoALRAv0CJQNMA2sDigOqA8kD6AMHBCYEPARJBFsEcgSMBKcEzAT/BDgFcQWxBfsFSgaaBvQGWwfVB2EI+AiJCRIKcAodBdcEhgQ0BOUDjQM/AwkD3QK+ArcCyQLlAvcC/gIHAxMDEQMKAwID8gLdAskCtwKnApMCfAJkAlICOwIWAu0ByAGlAYEBYQE6ARYB8wDOAKgAigBxAE8ALgAYAA4ADAARABgAIAAnACkAHgASABEADwAFAPj/5f/S/8P/vP/A/8b/yf/L/8z/yv++/6z/n/+g/7X/5f8jAGQAtwAcAX4BwgHwARMCMgJUAnsCqALbAgcDJwNJA24DjwOzA9ID8gMQBCwERARXBGMEdASKBKMEuwTeBBEFSAWGBcgFEQZgBrMGCgd4BwkIfQglCbAJLwqPCv8EtQRwBCME0gN4AzMDAwPlAtsC5QL7AhEDGwMdAyEDKAMjAxwDGQMOA/sC5QLLArICmwKGAm8CWwI6AhIC8gHNAaUBeQFbAT0BFgHsAMYAowCGAHAAVgA+AC0AIgAcAB8AKgAzADUAMgArACAAHQAaABIABADx/9v/yv/C/8n/2P/b/9f/0f/G/6z/mP+U/6f/0f8RAFoAqAAIAXABxwEAAiYCTQJ1Ap8CygL4AiUDPwNUA3UDmwO8A94D/gMdBDcETQRfBG4EfASOBKMEtwTOBPMEJQVdBZ0F3gUnBnkG1QYzB6EHNgieCE8J1glPCrAK5gSfBF0EDwTAA3ADLgMHA/gCAQMWAyUDMQM7AzsDNQMxAyoDJAMhAxYDAgPsAtcCvgKlAooCcgJfAj4CFgL1AdEBpQF0AVIBPAEXAecAvwCiAI8AfQBoAFUASAA8ADMAMQA6AEMAQgA9ADoALwAkAB0AFQAJAPn/4//Q/8j/0f/g/+H/2P/Q/73/o/+X/6D/wf/4/0YAlwD+AGwByAEMAj0CXwKFArcC5wIOAzIDUQNoA38DngPBA94D/gMgBDwEUARhBHIEgASMBJ0EsQTIBOIECQU9BXYFuAUABkgGkgb0Bl0HzwdDCL8Icgn2CWoK0ArFBIgESgT/A7EDZAMrAxYDHQMvA0UDTwNXA1sDVwNRA0IDPAM5AzEDKQMRA/kC2wLBAq0CmgJ9AlsCOAISAu4BywGiAXYBUAE1ARMB6QDGALEApQCXAIIAZgBXAFQAVABOAFEAWABXAEsARgBAAC8AHAAOAAIA9v/m/9f/0f/Y/+D/4v/e/83/sf+d/6D/tv/i/yIAcADaAFYBzgEbAk0CeAKjAs4C/wIoA0YDYQN4A44DpgPCA98D/QMfBEAEWgRrBHoEiQSUBJsEpwS7BNQE8gQcBU8FiQXNBR0GaAawBggHfgf0B2EI4giMCQ0KgArrCq0EdQQ5BO4DoQNZAzEDNANGA1oDagN0A3YDcwNwA2oDXANQA0oDQAMzAyEDCAPmAsYCqgKSAnoCWQIzAgwC5gG/AZsBcAFIASMBAQHgAMoAvwC3AK4AnAB/AGoAaQBwAG4AaABoAGcAUwBAADgALwAfAA4AAQD1/+X/2P/U/9v/4f/j/9r/v/+c/5X/p//M/woAUQCkACgBrQEXAmECkQK7AuwCHAM8A1oDcwOGA5cDrAPFA94D+wMcBD4EXgR0BIQElASjBKoErgS2BMkE5AQHBS8FYAWcBekFOwaGBs0GIQeVBwsIfAj8CJQJHAqUCvsKlARcBCAE2AOSA1kDTwNoA4EDkgOXA5gDlwOMA38DegN0A2kDWgNLAzgDIQMJA/AC0wK2ApoCewJaAjgCFALiAbYBlAFnATwBFwH4AOEAywC4ALMAtwCtAJgAhQCEAIoAhAB2AG4AagBVADIAKQAoACgAFgAGAPv/6//h/+L/4//g/9n/xf+j/4L/h/+p/97/MwCLAPAAjwELAl8CsALpAhIDPANeA3UDigOeA64DugPLA+MD+wMZBDkEWgR6BJQEpQSyBLsEwATDBMsE2wT2BBYFOgVoBakFAQZTBqMG8gZGB6YHKAipCBQJmQksCqsKDQt7BEEECgTIA5ADbAN5A5gDtQPDA8EDuwO2A60DnwOVA40DfwNsA1kDQQMmAwoD8gLTArYCmwJ8AloCNwIQAtcBqAGFAVwBNgETAfUA3QDHALEApQCoAKgAnQCSAI4AlQCWAIwAgQByAFgAPQAqACYAIgARAAAA9v/u/+n/6v/l/9r/y/+w/4z/d/+D/7D/9/9WALQAJgHPAT8CmALuAjEDXAN4A5ADpAO2A8YD1APfA+0DAAQYBDQEVQR3BJUEsQTGBM4E0gTWBNgE3ATrBAYFJwVMBXkFugULBmMGsQYOB2QHzQdhCOMILwl+CTUKtQoZC2oEMAT6A8UDowOkA7gD1QPoA+wD6QPgA9gDzgPAA7EDoAOLA3UDYANKAzIDFQP2As4CqwKNAnQCVgIvAgMCzAGdAXkBVgEyARIB8wDSALMAnQCOAI0AlgCeAJ4AmgCZAKMAngCQAIEAbABbAEsAOQAlAA8AAgD9//z/+v/2/+n/1v/D/6f/h/96/4//xf8YAH0A3wBmAQsCdgLfAjcDdQOeA7kDxwPVA+UD8QP5AwAEDgQiBDgEUwRyBJMEsgTPBOIE6ATrBO0E6wTtBP4EFwU1BV8FmwXYBRsGZwa9BiQHfAfiB60IAglHCXwJNgq3CiELXQQrBAIE4APQA9wD9wMLBBEEEAQGBPoD8QPnA9UDvQOnA5EDegNlA1EDOgMcA/sC0gKtAo0CcQJRAiUC+AHGAZkBeAFZATsBHgH4ANIAqQCOAIEAhACTAKQAqQCnAKkAsQCtAKAAjAB3AGcAVgBBACgAEwAIAAIAAAD+//f/5v/P/7L/lv+G/4z/sv/0/0sArwAcAa0BPgKwAiQDgAO4A9sD7gP2A/8DDgQZBCAEJQQyBEcEXwR2BJEEsATPBOcE9gT5BPcE9wT6BAEFEwUvBU0FegW5BQAGQgaEBt0GPAd9B9sHoAgMCVEJhAk6Cr0KPQtfBDMEEgQDBAQEEwQmBC8EMwQwBCMEEgQDBPQD3gO/A6QDkwOEA3MDXQNBAx8DAQPkAsACmAJ0AlQCHwLrAb4BngF7AVEBMAEXAfcA0ACpAJQAkwCdAKsAtgC8ALoAuQC2AKcAngCRAHkAXwBOAD4AKwAbAA8ABQAAAP3/8v/d/8P/pf+L/4n/nv/R/x0AewDdAE8B3QFlAt8CWgO/A/gDFgQjBCYELQQ4BEIETQRZBGYEeASPBKYEuwTNBN8E8QT+BAIFAwUNBRQFGgUmBUgFbwWbBdkFJgZuBqoG6wY7B4MHRwjICBQJnQniCVUKxgpSC2AERQQ3BDoERQRUBFgEVQRPBEgEPQQtBBkEAgToA8MDsAOcA5oDiANqA0kDJAP/AuUC0QKwAoECUQIWAt0BvQGhAX0BVQEuARAB7gDFALQAqwCtALYAwgDNANQAzAC8ALQAqACaAJAAfQBZAEUAOgAsABkADQAFAAEAAQD2/+D/vv+d/4b/i/+q/+b/QQCqABgBkgETApMCEQOSA/oDMARJBFEEUwRgBHAEeQSDBI8EngSwBMYE3ATnBOoE7wT4BAEFCAUZBSoFMgUxBT0FYwWRBcQFAwZLBoYGvAYDB1IHqgdECNoIWQkKCjoKXQrdCmQLbARiBGMEbwR+BIIEfARxBGMEWARMBD4ELQQUBPYD2gPAA68DqQOQA3ADSQMeA/wC3wLIAqECbwI/Ag0C4AHAAaIBegFPAS4BEQHvANIAxgDEAMcAzgDaAOoA6gDdANEAzQDEAK8AlwB8AFwAQQAwACUAFgAPAAgABQAEAPf/1v+v/5X/j/+g/7////9nANoASgHFAUMCwwI8A7YDHQRWBHAEegSBBJEEpASwBLsEyATWBOME8gQBBQkFCQUIBQwFEQUXBScFOwVGBUoFXAWBBbAF4gUbBmEGnQbcBi4HgQfUB1UI2wh+CS4KQAqPCv8KfQuDBIoElASeBJ4EnASYBI0EewRpBFkETQQ/BCcECgTuA9cDvwOqA5IDcgNKAx8D/wLiAr4CjAJQAiwCCQLlAbwBlAFoAUUBMAETAfcA5wDiAOEA6ADvAPQA7ADmAN4A1wDYAM4AtACXAHkAXwBGADQAJwAdABQACgADAP7/6v/E/5//k/+k/7//4v8sAJMABAF9AfkBdgL7AnAD3wNCBIQEpQS0BMAE0wTjBOoE9QQFBRMFHgUmBSkFKAUmBSUFJQUmBSkFNgVJBVcFYQV0BZcFwwX1BTIGdwa3BvMGPgecB/cHZAjhCI8JNQp/CtEKNgurC6YEsQS+BL8EugSyBK4EpgSRBHgEZARXBEgELwQRBPQD3AO/A6IDhwNqA0QDGQP5AtoCsgKDAlECLAILAuUBtAGEAV4BQwEsARABBQEEAQMB/gD/AAUB/QDvAOcA4ADaANgAyQCuAJYAgABmAE4AOgAsACIAGwASAAUA9v/Z/7P/lf+T/67/1v8LAGAAxAAWAZ4BLQKrAi0DnwMKBGoEswTaBPEEAgURBRgFGwUlBTIFQgVOBVUFUwVMBUQFPgU7BTsFPgVLBV0FawV1BYgFrAXaBQ8GUgaWBtYGEAdYB7sHIwiACBAJuglQCqgK9QpEC9AL3QTfBN0E2wTUBMoExAS3BKQEjgR4BGQESwQ0BBkE/gPjA8QDpwOJA2YDPQMPA+oCzgKpAnwCUwIwAg0C4AGwAX0BXQFEASoBEgEPARIBFAESARQBEQEKAf4A9wDwAOwA4ADBAKQAlQB+AGUATQBDADcAKAAbABIAAwDp/8X/nv+J/5P/s//k/yMAfgDcACMBuAFbAtICVgPSA0QEowTnBA0FKAU6BUUFTwVWBWAFbgV6BYMFhwWBBXYFaQVcBVUFWAVdBWoFeAWFBZIFpgXNBfsFLwZrBqwG6wY8B5IH8QdPCLcIaQkKCmsKxAoOC2EL+gsFBQEF+gT0BO0E4QTSBMMEsgSbBIEEaQRNBDkEIQQKBOwDygOpA4kDaQNFAxwD8QLLAqECeQJWAjICBwLaAagBeAFeAUcBMAEhARwBHwEfASABJAEeARYBCAH6APMA6gDbAMIAowCKAHgAXwBMAEEANAAlABgACwD3/9v/uP+W/4z/nf/A//f/RQCmAAEBVQHhAXsC7gJyA/oDdgTbBAwFMAVPBWQFbwV8BYoFlwWiBasFsAWvBaUFmQWNBYAFdgV3BXsFiQWZBaQFswXJBe4FHgZSBo4Gvgb9BmUHywcYCGwI8wjACSYKfgraCjQLjgsvDCYFIgUWBQwFAgXyBOQE0wS8BJ8EgARkBEkEMwQfBAYE6wPJA6gDiwNuA08DLQMJA9wCqgJ/AlsCMQICAs4BoAGCAWkBTgE6ATMBMwExATABMAEtASgBHAERAQsB9gDfANQAzwCyAIoAagBbAEoAOwAtACUAGgAIAOn/xv+l/5X/nP+1/93/HgBvAM0ALwGNARcCpgIVA5kDHASTBPkELwVTBXUFkgWlBbIFwAXMBdcF3gXfBdYFxQW0BaYFnQWYBZcFnQWoBbYFxAXUBe0FEAY9BmoGmwbNBhkHfgfmBz0ImAgTCbQJKAqBCu0KUAvAC1EMRAU+BTQFKgUZBQMF9QTjBMYEpwSLBG4EWAQ/BC8EEQTyA9MDsAONA24DTQMtAw4D4AKmAncCUQInAvcBygGlAYkBbwFVAT4BPAE9ATwBPAFBAUABNAEpASIBFgHzANgA0ADOAMEAowCAAGIASgA1ACsAKgAhAAUA3/+4/5z/mf+p/8j/+v9AAIsA6ABMAbgBQwLLAj4DwQNABLAEFAVMBXMFlgW3BdQF6gX5BQYGEAYWBhEG/gXmBdAFvQWzBbEFtAW6BcMF0AXeBfAFCAYpBlIGgQa1BvYGTwexBx4IfQjJCDgJuAk5CqAKEguDC/ELbgxgBVcFTAU8BSoFGQULBfQE2AS6BKAEgwRnBFAEOwQgBP8D3AO0A4kDZANFAyYDAwPOApECZgJEAhwC6wHEAaIBiwF2AV4BTQFNAU4BUAFOAUkBQwE/ATgBLgEdAfoA0gDIAMIAtQCmAJAAbgBSAEEAOAA0ACQA/f/U/7P/pP+p/7v/2P8RAFsApgD+AGYB2gFhAtwCWgPfA14E1wQwBWQFjgW0BdoF/QUcBjYGQwZLBkYGMQYZBv8F6AXVBc4F0AXQBdAF1QXnBfgFCwYiBkQGcganBuMGLQeKB+kHUgi1CDcJuAkeCpwK3QpKC84LSAyuDHsFbwViBVAFPAUrBRoF/gTdBL0EogSEBGYETgQ2BCIEBAThA7wDhQNdAz0DGgPyAr4ChwJgAj8CFALpAcYBqAGSAYABaQFdAV0BZAFlAWABUgE8ATIBNgEzAR8B/ADSALsAtgCrAJgAgwBwAFsATQBGADkAGgDs/8T/rv+v/7v/0f/0/yUAbwC+ACABlgEIAn8C+AKBAwsEhgT2BEQFfAWsBdsFDAY6BmQGhwaZBpkGfwZVBi8GEwYABvEF6wXsBewF6QXsBfoFDQYnBkcGcQarBuQGHwdlB7MHCAiJCEgJ7wl2CqUKyQoQC3kLBwyMDPsMkQWEBXsFawVRBTcFHgUABd8EvwSkBIYEaQRRBDIEFgT+A90DtQOJA14DNgMNA9wCrAKCAlsCNwINAugBxAGqAZcBigF5AXABcgF2AXUBbgFeAUYBLwEqASgBGgEBAeEAxQC3AKoAkgB+AG0AWwBMAD0AKgAFANr/uf+s/7T/xP/g/wYAOwCLAOQARAHJATsCqQIgA54DIwSeBAoFWAWSBcgFBQZGBnoGqAbIBs4GwgahBm8GPwYjBhMGBwYABv8F/gX+BQMGEwYnBkUGagaaBtcGEgdTB5kH2wcnCKsIyAlxCrMKuQrcCjMLrAtBDMoMOw2uBaMFlQV/BV8FQwUoBQgF5gTKBK4EjwRxBFgEPAQYBO4DygOrA4oDYQM3AwcD1gKmAngCSwIkAgUC3gHBAagBmgGSAYsBhAGEAYMBfAFzAWQBUwFCAS0BHgEQAf8A5gDOALwAqgCUAIEAcABeAEoANAAaAPj/z/+z/63/vf/V//b/HgBbALUAGwGMAfYBYwLZAlQD1QNKBLkEIAVxBbAF7gVJBpYGygbyBgcHBwf1Bs4GlAZaBkAGLgYfBhQGEwYXBhsGIwYyBkoGbQaXBskGAwdDB4kHywcPCGMINAkjCqIKxQrHCggLbgvzC4EMEQ19Db4FtAWfBYUFaQVLBTIFEAXvBNYEugSWBHEEWAREBCAE7gPEA6MDgwNcAy0D+QLJAqACeAJNAiQCAwLrAdEBswGeAZYBlQGWAZUBkQGJAYEBdQFnAU0BMAEcAREB/gDhAMoAvgCvAJQAfQBvAGUAUQA1ABIA7P/H/7P/uf/P/+z/EgA9AHgA1wBKAbUBHAKNAgkDjwMTBHsE3AQ/BZQF2wUxBqkG6QYLByMHKwcgBwoH5Qa1BoIGZwZWBkMGMQYrBi4GNAZBBlcGdAacBsoG/gYyB3EHuAf+B10I3AiXCTIKVAqVCtoKSAvDCz8MwQxVDdsNwgWwBaEFigV0BV0FPgUcBfcE2gTCBKQEfARaBEMEIgTxA7wDmwN5A1UDKAP3AsgCmwJ0AlICLAIOAvYB3gG/AacBnAGbAZ8BnwGaAZQBjwGEAW4BTgE3ASgBDgHsANIAxQC+ALQAnQCEAG8AYQBSADcADgDi/8X/vv/Q/+v/CAAsAGMAowD0AGwB4gFIArYCNQO8AzwEqgQNBW0FwwUnBtcGGQcyBzwHOgcwByAHCwftBscGqQaVBoEGbwZgBlgGWwZfBmkGfgafBs0GAAcyB2MHqAftBywIwAhQCcUJEApiCrwKJwuiCxkMiAwFDY4N3A3RBbwFqwWSBXgFXwVEBSEF+wTaBMEEpAR+BFoEQgQhBPQDvAOVA3YDTgMnA/cCyQKWAmoCTAI0AhsC/wHlAdIBvwGvAa0BsAGrAZ8BlQGOAYMBawFNATYBHgECAegA1QDNAMUAugCpAI8AdQBdAEkALwAHANv/xf/N/+f/AgAcAEEAgQDGABgBjgEGAm4C5gJiA9sDVwTTBD0FnwX2BYYGIgdCB0wHSgc9BywHGgcLB/kG3AbABq4GnwaTBocGggaFBosGlQanBsYG9AYmB1oHkQfSBxYIaQgeCZgJ1gkaCngK6ApkC+YLXwzRDEYNrw3pDd8FygW0BZsFfQVdBUEFIwUABd8EvQSdBHgEVgQ2BBYE7AOzA4kDaQNIAx4D7wK+AosCXwJEAjQCHgIEAusB2wHRAcQBvwHAAbgBpQGTAYoBfAFkAUoBKAEDAfAA7gDmANgAzAC/AKwAkQB0AFkAPgAeAPf/1P/H/9T/8v8QACwAVACTANgAMwGmARQCgAL+AocDDwSIBAEFaQXKBWEG7wZOB1wHWgdPBz0HJwcVBwwHAwfwBtoGywbIBsMGtgaqBqkGrwa7Bs8G8gYnB1wHkgfPBxAIVwizCE4JrgkKClMKwAo6C7cLNAykDBUNgw3QDfcN6gXSBbsFpAWFBWYFRQUmBQMF5AS5BJQEcgRJBCkECwTlA68DgwNsA1ADIQPuArYCgAJZAkICMgImAgwC9gHmAdsBzwHHAcUBxAG0AZYBggFzAV4BSAEqAQIB8QDwAOMA0wDGALsApwCNAHAAVAAxAAoA5//U/9P/4P/3/xgAPwBsAKoA7wBUAcQBNAKfAhYDnQMjBKgEKAWQBQIGvAZFB2QHawdgB1EHOQceBw4HCAcEB/wG9QbzBvsG/AbrBtgG1gbfBukG/AYsB24HrAfkBx0IWwioCAcJZQnVCUMKrQoiC6QLFgyIDPkMYw23De0NCg73BdoFwwWpBYsFaQVNBS0FBAXiBMEEngR3BEUEHQT8A9cDpwN/A2UDTAMeA+QCsQKHAl8CQQI0AicCDwL7AewB4AHZAdEBzAHMAcMBpgGEAXABXgFRAUEBIwEFAfQA4gDRAMMAuACnAI0AcwBUACgA/P/f/9f/3P/x/wwALABUAIgAxwAOAXMB5QFbAswCQgO7AzsEvwRBBbMFRgYWB2AHdgd1B2UHTwczBxkHDAcFBwUHDAcbBysHNgc1BycHEAcCBwMHDwcoB2AHoQfaBxgIWgieCOwIQgmdCQ0KigoHC30L6wtTDMgMPw2XDdUN/w0XDvwF4gXKBa4FjAVsBVYFNwUKBdoEtQSeBHgEOwQMBOEDugOWA3oDZwM8AxID2AKwAo0CaAJOAjwCMAIkAhQCAgLwAeYB4AHZAdsB2AGuAYkBcAFdAVgBVwFJASwBCgHqANUAxQC0AKIAiwBuAE4AJwD8/+D/3P/n/wMAKABMAHIAqQDtADgBlgEBAnAC4QJaA9cDWwTgBGIF1gWwBlYHeweJB4IHbwdRBy8HFgcPBw8HFQcjBz0HXAdxB3QHaAdPBzEHJAcvB1AHiAfIBwQITQiWCOAINwmMCecJWwrfClgLvgsmDJsMHw2GDcMN7g0QDiQO/wXnBdAFsQWNBW4FVgU5BQwF1QSrBIcEawQ2BAME3QO6A5kDdgNRAzADAgPNAqgCjAJzAl0CSgI5Ai0CIQIOAvsB8AHsAecB2gHHAacBiAFwAWIBUgFNAUoBOwEaAfUA2wDHALIAnACCAGIAQAAhAP7/5P/h//D/EQA4AGEAiwC/AAYBVAGzARYCfALtAm0D7QNxBPsEhQX+BcEGdgeRB5UHiwd4B1sHOgcjByEHKgc4B04HcAeRB6IHnAeIB24HUwdFB08HdgeuB+8HMQiBCM0IGQl0CdYJOAqnCh4LkQv3C3QM8QxgDawN3w0EDh8OLw4DBuwF0gWuBYYFZwVMBSkF/wTOBJMEdgRbBDYEDATgA7gDjwNqAzcDDQPnAr0CpgKcAogCawJQAjoCLAIjAhQC/gHvAeYB4gHVAbwBmwGEAXQBYAFHATcBNQEsARQB9gDnANYAvACeAIMAYAA8ABcA/P/v//L/AQAgAEwAewCnANsAIgFvAc4BNgKbAgkDhgMGBIoEFwWpBSwGDgeRB6gHqAeZB4QHcAdYB0cHRwdSB2IHgAetB88H0we/B6QHjAd1B2wHewebB8gHCAhSCKwIAwlcCboJHwqLCgALcQvTCzgMwQw7DYwNxQ31DRgOMA5ADgQG6wXSBakFewVbBT0FFwX1BM0EnwR7BFwEPQQaBOcDsAN/A1gDKAP5AtoCugKpAp4CjgJ0AlUCOgIsAiMCFwL/Ae4B4gHaAckBtQGbAX8BcQFgAUwBOgEwASMBCwHwAOUA2wDDAKAAgQBgADQADQD7//n/AAAWADgAYQCQALsA8gA8AYkB4AFIAq4CHQOVAxUEmwQtBcwFVgY8B6kHvge/B60HlweGB3YHbwd0B3sHhgekB9MH9QfwB9QHuQejB5IHjgedB7YH4QcdCG4IzQgxCZ0JAwpmCtIKRAuyCw8MgwwFDXMNrg3eDQkOJw49Dk0OCwbsBc8FpQV4BVIFMQULBecEwwSfBH0EWgRABCEE7QOzA4MDVgMmA/kC4QLQAsACqgKUAn8CZQJMAjwCLAIbAgcC9AHrAdgBwgGwAZkBgAFzAWsBWwFJATMBHgECAegA2gDOALkAmgB3AFMALQAQAAcACwAVACgASQByAJ4AzgAGAUsBlAHqAVACuwI5A68DIgSrBEcF9wWEBlMHuAfPB9MHwwesB58HlweZB5wHnwemB8gH7gcKCAII6QfRB74HsQeuB7sH1gcACD8Ikgj4CGoJ2QlCCqsKIQuTC/YLXwzfDFkNlw3HDfINGA42DksOWQ4WBvUFzwWlBXkFUwUwBQkF5ATBBJsEdQRVBDcEGgTpA68DfwNTAyoDCgPwAuMCzQKyAp4CigJxAl4CTgI9AigCEQL9AewB1AG+AaoBmwGEAXgBbQFfAUkBMAEYAf4A5QDSAMAArQCSAHAATQA1ACEAGwAfAC0APwBbAIMAsADjAB4BXQGcAe8BTgLHAlMDxwMrBLUETgUnBs4GZgfAB+AH6AffB84Hwwe/B78HvgfEB9YH9QcTCB8IFQj9B+UH1gfPB88H3gf+BzAIbwjGCDUJqAkVCoMK9gpxC9kLPwy4DC4NhA27DeENBA4mDkMOVw5lDhUG8QXMBacFgAVbBTkFEwXrBMUEnQR0BE4EKwQLBOIDpwN2A1EDMgMWA/wC5gLRAr8CrQKXAnwCaQJaAkUCMQIeAgYC7gHXAcEBrAGZAYgBewFwAV0BSAEvAR0BBwHvANgAwwCvAJMAbgBQADoALgArACwANQBMAHAAmgDGAPoAMQFoAaUB8AFSAtICdgPnAz0EwQRJBUEGEAeRB9wH+wcECPwH8AfqB+sH6QfnB/AHAAgUCCgIMAgiCAcI8QfnB+QH5wf4BxwIUgiaCP8IcgneCUoKugo2C64LGgyODAUNZg2qDdIN9Q0VDjMOTg5hDmsOFQbwBcoFqQWFBWEFOwUSBeUEvgSXBHQEUQQqBAQE2gOlA3sDWgM5AxkD/wLpAtMCyQK5Ap8CfQJmAlMCRgI0Ah8CAwLuAdsBxQGuAZ0BjQF/AW8BXwFIATUBIgENAfUA3QDFAK4AkgBwAFMAPQA0ADUAOQA+AFgAhACwANsADAE+AXIBqwH6AWgC+gKWAwwEWATABEUFbAZXB8MH/wcfCCcIJggkCCQIJggkCB8IGwgbCCMINAg5CCcIBwjtB+cH6Af1BxUIRwiFCNUIPgmsCRMKfgr+Cn0L9QttDOIMRQ2RDccN6w0KDigOQg5YDmcOcQ4VBvAFygWpBYUFXQU1BQkF2gSyBI0EbgROBCwEBQTZA6gDhANqA0oDJwMLA/MC3ALKArMCmAJ8AmcCVAJAAjECHgIJAvgB5QHOAbQBpQGWAYgBcgFaAUgBOwElAQwB8gDVALYAmwCGAG4AVgBCAD0ARQBNAFQAZwCSAMAA6QAUAUQBegGxAfsBZwL6Ap4DDQRVBKYEOQV7Bp4H4wcXCDcIRAhNCFoIYghgCFkITQhCCDgINgg9CDkIIwgHCO8H6AfwBwwIQgiGCNIIIgl+CeYJTQq5CkcL0AtBDLYMLg2HDcUN8g0PDiYOOw5QDmQOcg58Dg4G5QXBBZsFdgVOBScF/wTVBK4EiQRoBEYEIAT2A84DqwOIA2wDUgM3Ax0DAwPrAswCrQKQAnoCbQJeAkUCMAIiAhYCBQLxAdsBxAGvAaEBlQGDAWsBUAE5ASIBBwHoAMUAqACTAIUAdABiAFcAVQBZAGEAbQCBAKoA1gD4AB0BTgGEAboBAQJpAvcCiQPyA00EsARNBZ4Gxwf6ByUIRQhYCGcIdwiECIkIhgh5CGQIUghLCEgIOggeCAgI/wcBCA0IMgh5CNEIJAlzCccJMgqfCv0KhwsRDI0MCQ12DcQN9A0WDiwOPA5MDl4Obw5/Do4O');
    const gale=new Float32Array(remote?0:121*57);
    for(let i=0;i<gale.length;i++){
      const h=galeBytes.charCodeAt(2*i) | (galeBytes.charCodeAt(2*i+1)<<8);
      gale[i]=(h>=32768?h-65536:h)*.01;
    }
    function smoothRamp(t){
      t=clamp(t,0,1);
      return t*t*(3-2*t);
    }
    function galeHeight(x,z) {
      // Rotate the measured strip so the flight path faces the eastern rise.
      const step=2*1.0117467945795;
      const u=clamp(60+(x-z)*Math.SQRT1_2/step,0,120);
      const v=clamp(28+(x+z)*Math.SQRT1_2/step,0,56);
      const i=Math.min(119,Math.floor(u)),j=Math.min(55,Math.floor(v));
      const k=j*121+i,a=u-i,b=v-j;
      return (gale[k]*(1-a)+gale[k+1]*a)*(1-b)+(gale[k+121]*(1-a)+gale[k+122]*a)*b;
    }

    // Cinder Vale follows a broad basalt trough toward the lander. The two
    // soft shelf bands sit above the trough floor and fade into shared Gale
    // reference terrain. They stay outside the level landing pad.
    const cinderAxisLength = Math.hypot(shipAt.x - siteDeposit.x, shipAt.z - siteDeposit.z) || 1;
    const cinderAxisX = (shipAt.x - siteDeposit.x) / cinderAxisLength;
    const cinderAxisZ = (shipAt.z - siteDeposit.z) / cinderAxisLength;
    function cinderFieldAt(x, z) {
      const dx = x - deposit.x, dz = z - deposit.z;
      const along = dx * cinderAxisX + dz * cinderAxisZ;
      const cross = dx * cinderAxisZ - dz * cinderAxisX;
      const across = Math.abs(cross);
      const width = 5.5 + geologyNoise(x, z, .075, 3089) * .48;
      const lengthFade = Math.exp(-(along * along) / 648);
      const valley = Math.exp(-(cross * cross) / (2 * width * width)) * lengthFade;
      const innerShelf = Math.exp(-Math.pow((across - width * .91) / .72, 2)) * lengthFade;
      const outerShelf = Math.exp(-Math.pow((across - width * 1.48) / .94, 2)) * lengthFade;
      const gate = smoothRamp((Math.hypot(x, z) - 6.2) / 4.8);
      const exposure = Math.exp(-(cross * cross) / 330) * lengthFade * gate;
      const relief = gate * (-.56 * valley + .105 * innerShelf + .065 * outerShelf
        + .028 * geologyNoise(x, z, .31, 3097) * valley);
      return { width, valley, innerShelf, outerShelf, gate, exposure, relief };
    }

    // OSIRIS-REx Altimetry Working Group, global 3.25 m DSK v021a.
    // See _dev/bennu-topography.py. +X east, +Z south, +Y radial at
    // 55 N, 300 E in kernel frame 10106. Nightfall is a fictional site.
    const bennu=body===111955&&!coreWorld;
    const bennuField=bennu?atob('TVVbb36EfIGHjJCVnKCorq62ydrd287Ix8bIzMLCvLezq6mrqrKgoKGUioWCend1bW1sZWNgWVdUUldbYnSBfYKHjJGWnqGntK+2297m283Ly8nJy8TCvLaxqqeooa2gpKOZjoeHh3VzcXJubG1nYF1ZVVldYG12foeHjJKYnaCmubO41N3g2M/MzMvNzsjBu7exqKanoqilpKOZkoqKi3d4dHVxdXZsZGFeVlpeY2x0f4mGjpObnaGotba6xM7f187MzcvN0NHPxL6yp6WnpqWjo6WdmI6Nhnx8eXd4endzamZlWF1iaW51fIiIkZadn6Kqt7q7vcXf08zMzczN0szc3MO1raioqqOgoaKgm5OOh4F/fXl6e3V0cGpoWmJobXN4foWOlJifo6WtvL6+ucHT0MzLzczMzsTc3cSysK6ssqOgoJuenp2YioOHgn59fnl1c29lX2VtcHZ+gIaPlpugpKeot7/EwsPKzs3Nzs/Mx8LV0LWwrqyuvKWhoZyeoJ+dlouSh4OEgn57eHBlYmduc3qDgo2Ol5ufoqqrsrzDx9Hd0tDR0NHOyMHDwbGsqqivt6iho6KjoZ2Tl5WPiY2Pg35+em9rYGlzd3uEhZiTmJufo6yzusHEx9Da2NTV0tPSy8O/t7atp6asrailo6KmopqNkpGMjZKPhIF/em95bXR5gIKEiJaXm56hprC9v8rMxc7O0NTX1NTTysXEurixqaWioqarqqapoZeRkY2Ii5CLhIR9eHJ1dIqMjYqKjJSbm5+krK7DwMPLxcjJys7T1NXWy8bBu7WuqqSgnJyhqLCuopqWkY6HhouKhIN7fHhobYWWmpeUkJWbnJ6kra7Dw8DDw8bKzc3P0NLUz8nCubOuqqegn5uZm6Spp5+cmJCHhoeLiYZ+fHhpZ3uXmZefj5WaoKGmq7THxcLBxsjJ0M7Ozs/QzczIvLSwraqkop2al5edp6GelZKLh4eJiYx+eG9raG6Ek4yTj5Wco6Wnq7nEwsPBx9DL0tTSz8/Pzs7Nwbq0sa2npKGdmJaapZmYjZCQh4aAfYh+f3JtaWdqfoaJj5aeo6aprrjFwMLAxtTS09bi593R0t3RxL25tbGqpqWhm5iYnJGOiJCVhoF7gYSCgIByZmNzeYaQkJqfpqqrsrzFwMG/xMzLz9DY6/fY1u/hx724t7ezqaemoJ2dmZOPioyOhn1+iYOBfntxYWJ2goiSkaeqq66vtcHBvL/FzMfCydHQ3OTZ3u/qysG6uLa3r6yqp6SjopuSjIiIj4mDjYt+fnNtYGNzgomRmaixsLCyucG9u77CzMfOytLW2dXS2OPywsG/vbi1sa+tqaqoq6GYjoiEi5eZkJJ9f3N5YmJwgIeOnKKmqa60ub66ur/AyM7Yz8/U1tHRzc3dvLi7wLu0s7CurLCysqSakYqDgYuTjIR9goWIbWhwe46OmJuhoaa6t7y8u8DCx9XWzsvP19HSzsfHvra4uraysbOvsK+2saSakYuFgYSHiIF/hpGYb3J1e5WQmJmgp6e8tre8vr++ydTRzcvP1dLSz8fEvrm6trKwsLWysa6trKOYko2Jg4WCgYqKjZSZZnB2f4+TmJyhqayxr7a4u7u3v8nMy8nPz83PzMTEv7i2s7OysLCvsbCuqKKYlJSPiYJ+eYKQk5aLYnB2g52Ylp2hpaiuscG2t7i7ubvAxMbKzMjIysPFurWxr6+1s66trq6voaCYm5mViX57d4KSjZNcYXBylq6nmJ2hpqu1tL+1tbe9ube3vMLHycbGyMC9t7GvramssK2rqqqtpZ2bn5mShX59fIaQioFgYmxxo6OonZ6iqLS1uLa2tbi5tbO0uMDExsjFwsi9t7Ourqupq6iqpq6xsaWcl5GMg39+doGMi3t2Ymlzk5mZmp6kqLW3t7e3tbW2sbCztb/CxcnExNXa0sGurqyrqaSpp667vqWdnpKLkIR/dn18e3BpYmp6f5KTm6KoqLW7trW3trO1rbCys7m+xsrG0OHk5+LOrqeop6Smp626taOfo5qOlJKJfHZyYlxdYWqBeY+Tnp2mpqy2sa6xtbOyrbGusbi2vcrN0+Pp6+bkuamnpaOkp6muqZqipqCViIiMin5rX1tZY2qJgY6RmZmgoqSrqairsLW0sLGusru0uMW+x+Hs5uLWt6yqpqOipaehnZWnsKmWhoOFg39nYmJaaG6Ji46Sk5WZnZ+ioqSmqrS2r7WurbW1tb+4ucfa2c3AuqyqqKSlpaqkmJeksKqJhH9+fHRmYWFcbXODkJOSkJGTmZ6cnp+jpauutLqprbC3uru4ubu8wb63tq2rqqioqKmlo6GhqJSIgH96eXFmYmFec3p6kZaTjI2QlJqYmpugoqaqt7mqsLG3vr25uLu9v7m2urCurq2pqKinqp6ino6PhIB6dW9oYmBfe357goqRiYmMkJOUlpecn6KorrKurK+2vLy6ub7Cx765u7aysbCsqqmppZKZlZKPiIaBcm5uY19deoB7fICHiYeJjJCSkpOYnKGnqKipq62xt727v8HIzcW9u7m2s7GtraaomJOTkI+Oh4OAdXZuZ2FYcHp+eHyChYWFiIyQkJCTmqSlqKirrrSvs7y+w8XHz8rBvry5trGrpqSmm5SQjo+JgH97cHdmZGFXfn9/dXd8f4GHhIeMjY+RmaWlqauusrWxtLu/xMbFxsTEwsC6uLCnoKSon5uei4+Jf353cHFqY1tVfId9dXV5fH6JgYSJipCRlqGlq66vs7Kztrq+wsPDxMXFwcG7tK6koaSnp5+ehIaIf3p1eXRqcHBXZW1ydHd5en2Af4OHiY+Rl5+lrK+vr6+ytrm8v8DBwsTBwL+8ta2mo6SlqpmXi4SGg3t6fG1seHtXX2JpcHR4en6AfoGFiY2TmaCmrK6urq6vs7i6vb6+v7+9vsHAtrCqpKisqpGSjYaFg354d2toc3teWGJlbnB1eX+Df4KHi5CWnKOnqqusra2usbe3u7u8vby7u77As7CqoqOqo5GNh4OEhYN2c3BoaGlbUFpha21yeH2Af4SLj5OboaOnqqqqrKysr7Gyt7q6urq5uLi9rq6noqCVlI6EgH+BhYF1Z2tqXVlbSlNbY2hvdnqAfoWNkpaboqKlqamorKuqq6yssba3t7a3t7WzqqikoJuUko2Dfnl0fXpwZWdoXFNWRk1WXWRqcneAgYaNkpaboqGip6enq6inqKiorbGxsLW0trGpq6ihnZiUkIuIf3p2d3tzZWNiYE9NQ0pSWGBob3Z9f4eMkZWZnp6foaSlp6alpqalqK6qq7a1sq2pqaSfnJmRi4eKg3t4dHV1ZWViY1NNQUhOVV5mbHR4fYSJjpKWmpucnp+lqaSjoqOhoqmlp6uuq6qqpp+ZmJmKioWDgHp3dXF3Z2tlYFRUPkdPVFxkaW91fIGGi4+VmJaYmpukpaGfn6CdnKOjpKSlpKWmpZmWkpCIiYmFf3lzc2xnZG9tZFZJO0VNUlhhZmxxd3yChouOkpKTlJeem5yanJuamaGioaGgoJ2ZpJWVjoqFg4OCgoVxcWtjX2ZrbW9UOkFJUFddY2hucnZ9gYeIjY2PkpOalZaVlZaXl5uen6Gkn5uWnZCNiYWBgH59eoFxc21kXWBmbVZUNz1GS1RXXGJqbnF4fYKDh4uMkZGUkJCQkJGSk5WZnKGnoJmVko+LiIR/fnt9dXNub21nX1pZYUs7MzhBRE5SVVxjZ21yeHyAhImMjo6OjIyMi4qMkJGVm56gmpWSj4yLiIR/fnl4cW9samxsYltLT05BLjY7QUtPT1hcYWhtc3uAgoeKi4yKiImHhoeKj5CSmZuclpKQjIyMhYSAgnt0cG5qZGJlZFxMQDw5LTI2PkdMT1NXWmNqcHp8gIWDiIqJhYWCgISIi42Pl5aYlI+Ni4iIhIGDg3p0cXFqZ2FbW1tSQjs3Jy0yNz1ESlBSVl1la3N1eXt5f4WEgX99fICFiImNk46NjYqKiYiFg4ODfXhzcXVlY2NoZ19ZQzs4JCwuMzk+QUZMUVdeZWxuc3V3fH98gn16fH+ChoiKioyLiYWFi4aDgoJ7d3NxbW1lX1leYF5GQjs2IioqLjU5PEFGTFNZYWRocXV0eH55fXt6enyAhYiDg4mNhoGCiX97e3dzcnNwaWZkZF1QS1BEPzk1Gx4kKS4zODxCSU5UWl9iam5vbXR0dXZ3d3p9goOAgIWUhXt9gHlzc3JvcXR0amJgXldRR0ZBOzg1FhkfJSkuMzk/RUpRV11iY2RlZmxxdHZ2d3l6fX97eXd5eHN1enVtbm5vb3JvY2ZmVFRYSkI/Ozc4VVVWVlZXWFpcXVxdXl9hYF5eXl5eX19fX2FhYmNjZGRmZmdpaWhnZmVlZWZnaGdmZWVkZGNjZGNhX19fXl5eXlxdXVtaWllYWFdXV1dWVFRUVVVVVVVUVFRVVVZXV1hYV1dXV1dXVlZVVFRTU1NTU1JRUFBPT1BQTk1OUFBQUVNTTElMTk9QUVJOSUdHR0ZGRkdISEdGR0hJSEdHSEhIR0hJSUlHRkdISUhJSktIR0dHR0hJSUtNTkxNT1BSUlJPTU9PTU1OT1BPTk5NTU9PUE9PUFBQUFBPTk1NTUxNTUxMTExNTU1NTk9RUE9PT09OT09PT09NTEtLTUtLS0xLTExMS0tMS0pJSUlISEdHRkZGRUVFRURERUVGRkZGRkZGRUVFREVFRERDRUdIRkVERERERERERkdISEhLUFJRTk1OTkxKSkpKSklISEdISEhISUlJSUlJSUlJSUlJSktLTE1OT09PT1BRUVJTU1JSUlNTVFNUVFRUVFRUVVZXV1dYWVpaXF1hZGViYF9fX2BgYGBgYWJjZGRkZGVmZmZnZmZmZWVmZ2hoZ2ZmZmZmZWVjYWBfX19gXl1eXV1dW1lZWFhXVlVVVVVVVVVVVVRUVFVWVldYWFhYWFdXV1dWVlZWVlVUU1NSUlNTUlFQUFBQT09OT1BQTk1OT01LSkxOUFBOS0hHSEhISElIRkdJS0tLSUdISUlKSEZISkhGR0dHR0dHSEhISElKSklKS0tLS0tMTUxMTE1NTExMTU5OTk5PUFBPT09QUFFRUVFRUVFPTk9OTk5OTk1OTU5OTk5OTk5PT05OTk5PTk5OTk1NTEtLTE1NTU1MTE1NTk1NS0pJSElISEhHRkZGRkVFRUVFRkZHSEhHR0dHR0dGRkZGRkVFRURER0hHRkVFRUZGRkZGRkZHR0hISEhJSkpKSkpJSUlJSklJSUlISElJSUlJSUlJSElLS0tLTE1PT05PUVFRUlJSVFRTVFRUVFRVVVRUU1NTVFVWVlZXWFlaXF1dXV1fY2NhYWFhYWFhYmJjY2NkZGVlZWZnZ2ZmZ2doaGhoaGhnZmZlZWRjY2JiYWBfX19eXFxdW1paWVlYV1dXV1hXVlhXVlhZWFdXWVpaWVlaWllYV1dXWFpZV1VUVFRUU1NSUlJSUlFQUFFRUE9PTk5OTUtMTU1NTEtLTE1NTk1LSUlJSEhISUpLS0pHRkVGR0hJSEdGRklLTEtLS0lISUtMS0pKS0pKS0xNTExNTU5OUVJVV1RRT1FSU1NRT1BRUVFRUlJRUVJRUVFQUFFSUVBQUVFQUE9PT09PT09PT09PT09PT05OTU5NTUxNTUxOT01NUVBNTElJSUlIR0dHRkZFRkZGR0dISEhISkpKSUlISEhISEhJSUhHRkVFRUVFRkZGRUZHR0dGRkZHR0ZGRkZGRkdJSkpJSUlJSkpJSEhJSUpKSUlJSUhISktLTk9NTE1OUFRVU1RUVFRWWFdVVFVUU1NSUlNTUlJTVFRVVVZWV1lZWlpbW1tcXV5fYGFiY2NiY2RkZGRlZWZnZ2dnaGhoaGhoaWppaGdoZ2ZmY2JiYmJhYF9fYGBdXF1cXF5cXFxbWllZWllZWlpaW1pZWVpcW1taWltZV1dVVVVUVVZWVVRUVFRUVVNSUVFRUFBPT1BQUE9OTk1NTk1MTExNTU1MTEtKSklLTUxJSEdHSElKS0tJSUtKSUlJSEhISEhJSUlISElJSk1KSElKTExMS0tLTExOTk9PUE5MTU9UV1hXVlNTWFdTUlJTU1NSUVFRUlJRUVJSUVFRUlJTUlJSUVFRUVFSUlFRUFBQUE9PT09PT05NTk1MTExMTExLSklJSUlIR0dHR0dISUlJSkpJSUlKSkpKSkpKSUlISUlKSEhIR0dHRkZEREVGRkZGRkdHR0ZGRkZHR0dHR0ZGRkdHR0dIR0dHR0dISUpKSktMTE1OTk5LTE5PT09PTk9OTlBRUlRXV1ZRUFBQUFBRUlFQUFBRUlNUVFRVVlZXWFlaWlpbXFxcXV5fYGFjZGVkZWZoZ2dnZ2hpaWlqamlqamlpaWlnZ2hmZWNjYWJhYWBgYGBgX2VoZ2JfXV1cW1xcXF1dXV5eXl5dXFxbWlhYV1ZXV1ZUU1JTVFVUUlBQUFBQUFFRU1NSUU9OTU1NTU1NTUxNTUxMTExLS0tLTEtLS0tKSklIR0hHR0dHSUpJSUlJSk1OTk5NTEtJS01MSkhISUhISUpLTE1PTk1OTk9PUFFRUVBQT09OTk1PTUxPUE9RVFRTU1VUU1NUVVRSUVJUU1NSUlJTVFVVVFNSUlFRUVFSUlJQUVJTUVVbYVtRT05OTk5OTU1NTEtKSklJSUlJSUpKS0xMTExMTExMTExLS0tKSUlJSUhISUlHR0dGR0ZERERFR0ZGRkZGR0dGRkZGRkdISUdIR0dHR0dJSUlISEhFRklKSElJSkxLSUlVWVlYWVdST05PT05PT05OTk5NTU1OT09OT09PUFJSU1NSUlNTVFVVVlZXWFpbXV1cXV1eX2BhYWJjZWZnaGlpaGptbWtsbGtsa2ppaWloaGdpamxsa2hmZ2NiYmRiZWhmYmFfX19fXl9fX19fX19eXV5dXFpYV1dXV1ZWVVRTUlJRUVBQT09OTU1MTExMTUxLS0xMSUlKSktLS0tLS0tKSklJSEhJSktKSkpKSktLSkhHRkVISUZFRkdISUpJSUlISElKS0pJS0xMTEtKSktMTE5PT09PT1BQUFFSUVJSUlJSUlBPTk9QUVFRUlJTVFRVVlhWVVVWVVNSUlJTUlNTVFVXV1dWVVRTVFRTU1RUU1NTVFRUV1paVE5PT1BUVlVSTUxMS0pKSkpKSktLS0pMTUxNTk1NT05NTUxMS0tLSkpMSUdGR0ZFRUVFRUVFRUZIR0dIR0pHR0dHR0dIS01LS0pIR0dHR0hISEdISUhISEhJSUxKSU1OU1haV1NOTUxLS0tLSkpJSkpKS0xMTU1NTU5PT1BSU1NTUFFSUlNUVFRVVldYWVlZW1xdXl5fYWJjZGVmZmhpaWlqamtsbW1tbWxsa2trampqa2tqbmpoaGdnZmVlZWRkZGRmZGNjY2JhYF9eXVxbWllYV1ZYWFhXVlZWVlRTU1ZTUE9OTU1MTEtMS0tKSUlJSEhHR0dHSEhJSUpKSkpJSUlISUlHR0dIR0hJSUlKSEhISEdHS01PTUtJSUlJSkpKSklJS09NS0tLS0tNTExOTk1NTU1OTk9QUVJTU1NVVFRTU1RTU1JSU1RUVVdWVFVXWltaWVlXVVVVVVVVVVRVVVVWV1lZWVlYWFhWVlVYWFdWVlhYVFRTUlNSUFBPUFBTUE1MS0tLS0tLTExMTE1NTU1NTExOT01NTk5NTUtLSkpJSEhGR0ZGRkRDQ0RDQ0ZKR0hHR0ZFR0lJRkhHR0dHSEpISUhISEhJSUlJSElJSUlKSkhIR0dHR0lLSklJSUlLS0hGRkZHR0dIS0pJSUtLTE1NUFFQUFBQUFNVU1JSU1RVVVZWVldZWlpaWltcXl9gYWJlamxpaGlpampra2xubm5ubm5ubmxsbW9xcW1ra2pqaWlpaWpqaGhnZ2ZnZ2RiYV9dXVxcWFVWWVpaWFdVVVVUVFZVUlBOTUxMS0pKSkpLTU1LSklIR0ZGRkZHSEhHR0ZGRkdISUlJSk1LR0ZHRkZHR0hKS0tLS0pKSkpNT05LSkpKS0tKSkpKS0xOUVFPUE9PT1BOTU5OT1BQUlRVU1VWVVZWVlVVV1dXWFhWVlZXV1hZWVlZV1ZYWVpaWFdZWVlbWl9hXltbW1xbW1tbW1tcW1pYWVlZWFZWWVhUVFNSUlFRUFBQT09PTk5OTk5NTk5NTU1NTk9PUFBPT09QUVNPTUtKS0pKSUdHRkVERERDQ0NCQkJCQkREREVFRUhJSEhISElKS0lISUpISUpJS0pKSkpJSUlJSklJSUlKSkpJSUhGRkRDQkFCQ0NDQ0RFRkdISElJSktNTU1OT09PT1FOTlJVVFJUVlZWVlZXWFhYWFlZWltdX19fYGFhYmNkZWZna25tcW1ubm5tbW1tbGxtbm5ubWxsbG1ubWxsbm5sbGxqZmRjYmBeXFpZWFdWVVVVVVVVVVRUUVFRT05OTUxMS0tLSklIR0hJTVFRTElIRkZGR0dHR0hKS0lJSUhJS0pJSUhFREZHTlJOS0pLSkpLS0xMTExNTExMTExNTU1NTlBRVFdVVldUUlNTUVFSU1NTVFVVVldXV1hYWVlaWlhYWVlZW1taWVpcXFxcW1xdXV1dXFtaWltbXF1cXV1dXl1dXl9fX19gX15dXVtbW1paXlpWVFNUU1JRUVFSUlJRUFFSUlJTVlFSUlFSU1NSUlJSUlJRUVJTUlNWU05MS0pJR0hHRkVDQkJCQUFBQkFBQkJCQ0RFR0dHR0dISUlJSUlJSUlJSUpKSUlJSUpKSktLS0tNTEpJSUhHRENEQkA/P0FCQkNDREVGR0dISUpKS0xMTU5OTk5OTU1NTk9RUlFSUlNTVFRVVVZWV1hYWFlaXF1fYGFiYmNlZmdoaGlsbWtsbW5ubm5ucHBvcG9yb29vcW9ubm5ubW1uamtqZ2ZlYFxbWVlZWVlYWVxfYl1YVFFRUU9MS0pKSkpJSEZERUVGR0hNUVJPTkxJR0VFRkdGR0lHR0hISElJTE5NTElFRUlIRkZISkpLSktOTkxNT1RWVlFQUVFTVFJTVFVWWVhZV1dXV1dXWVdXV1dYWFhYWVlaW1xcW1tbW1tbW1taWVlaWltdX2NkY11cXF5gYGJiXmBgYWFhYmJhYWFiZmNiY2NiY2FfYF5dW1lcWVdWV1dXVlVWVlZVVVVVVVRVVlVUVFVVVFRWVFNVVVVWVVJTVFNSUVFRUVBPTk1MS0lJR0ZEQkJDQ0NDQ0NDRERFSEpJSUpKS05PTkpJSUlJSEhISEhIR0dJSkpKSklKSEhIR0dGRUREQkE/Pj4+QEFDREVGR0dISElKS0xNTExNTU1NTUtLS0tMTE1OTk9PUFFSVFRTU1NUVVVVV1hZW15eXF1fYWJjZWVmaGpra21ub29ydnRycG9wb29vb3Bvbm5tbGxtbGxpaGhoaWdjXl1eX2BhaGhnZ2VhW1RPTUtKSUlJSUhISEdGRERFRUNEREVGRkdIR0dHRkZGRkRERkVFREZGRUNDQ0JCRkhJR0VESElJSktLS0xOTlBSUVFSUlJTU1RUVldZWVlZWFlZWlpaWltbXV5dW1tbXFxcXF1dXV1dXVxcW1xcXF1dXV9eXl5fYmNfX2BiYWJgYGFhYWFjZWZnaWlqaWppZ2hoZmZlZWRjYV5eXl9fYF1cXFtbW1tZWVpZWVhXVldWWFhYWVlYWFhZWllYVlZVU1NTUlBPTk5PT1BRUE9NTUxLSUhKTUpFRERERUZGRkZHR0dHR0ZGR0dHR0dHSEhIR0ZGRkZGRkdHR0dGRUZIR0ZJSEZEREZCQUBBQ0NERUVFRkdHR0ZHSElLS0tMTU5NTEtLTlJTUE1MTE1MTEtMTE1OTk5OT1FRUlNTVFZYXmFcXFxeYGJjZWdoaWprbXByd29vb3BxcG9vb29ubm1sbWtqaGhnZmdnZGFgX15fXl5eXlxXUk9OTUxKSUlISEZFRUZFRERHRUVEQkFDQ0NDRERCRUtLSURDRkZIRENFQkNFQkJBQkJCQURDQkdMRENFSU1RUVBQUlNUVFRTU1RUVVZWV1dXWFlaW1tcXFxdXl1eXl5dXl5eXl9eXl9fX19fXl1eXl5eXV5eX2FgYGFiYmNkY2RoaGZlZ2VlZ2hqbG9sbWxtbGxsbW1ramtsbW5paGZnZ2ZlY2JiYV9fYGFgX19fXl5dXV5fYGBeW19eXVxeXlxaWFhXVVNSUlJSUVJTUlJQUFBQUVJRT05MTE1MS0pJSEhJSUlJR0ZHR0dHR0dGRUVFREVFRUdGRURFRUVFR0ZDRUNDQ0JEQ0JAQkBDQEFBQURGR0dIRUVFRkZHSElJSUlJSkpKSktLSEpJSElJS01OTUxMSUhISEhJSktMTlBPT1JTUlFSVVhbXF9hYWJkZWZmZ2hqa2xubnBwcHBwcHFwb29ta2loZ2ZlY2JhYGBgX1xaWFhXVVRUUExKSEhGREVERENDRUVDRERCQUBBQUBAQEA/QEA/QD4+QEBAQz9AQURCPz5AQEFBQEA/P0BAQEBDQ0NEREVGR0lQTU5RU1VWVldXV1dYWFlZWltbXFxdXl9eXl1eXl1dXV1dXl9hYmNnZWNhYGBgYGBfX2BhYmNhYWJjY2VoaWhpaWpqamxtbG1wbmxsbG1vcHJyc3JxcXJ3dXJ1cW5ua2lra2dlY2RlZGJhYmJkY2VlZGRpYmVnZ2pnYF5hX15cW1taW1lZWVlbXVtaWFhXV1RTUlNTU1JQTk1NTUxLS0tKSEhIR0dIR0dGRkhJSEVDQ0NDQkFBQkJCRERBQUFAPz9AQT9ITkI9SEdCPT08QUFAQEJDREZGR0dHR0dHSEhISEdHRkdKSEFBQUNFRkZFREJCQkNDQ0REREVHSEhJSUlKSkpLTFFYXF9hYmBhYmVlZ2pvbG1vcHJ0cnJycnJycnNubGtpZmRjY2ZqamVaWFZVU1FPT09OT05NTUtJSEhIRkVERERBQEJCPj0+Pz49PT0/Pj0+PkI/PT48PT4+P0FDRT4/QUFAQEBAPj08P0BCRERERERFRkdJSUtNT1FYWVlaWltbW1xhX2FeXl9gYmJhYF9fXl1dXV1dXl9gYmFhYmRkZGRkY2FhYmFiYmNjZGVmZ2doamxsb2tsb3FycXNzc3Jxc3J3fXt9fHh3eXt6d3d3dnV3dXRxbW5vaWlpbGZmaGRkZWVlaW5wdWViYmFhYmFhYGBfX19fXl1eXV1eXVxcXFxbWlhWVFJRUVFRUE9PT05NTExMSkpLSkpKSUpKR0VDQkJBQD8/QEFHRUFAPj89PT09PTw8PTxAREA6Ojg5OTo9PD4/P0BDQ0ZGR0VFRUVGR0dGRkVEQ0NCQUE9PDw9PTw9Pj4+Pj8/Pz4+Pz9AQUJDREVGRkZHSElLTlBRVVhbXWBiZGZpbW9yfn56dnRzcnR1dHZxcG5saWZjYWBfXltZV1VST05MSkpKSktJSUhHRURDQT4/QD49Ozw8PT4+PTs7Ojs7PD08Pjw6Ozw+PDk5O0BAPkBAQUFBQkNDQEBBQkNDREVFR0lMT0pLS01QUVNWWVpcXF1hYF9gYWJiYmNkZGVmZmVlY2JjY2NlZmdmZmZnZ2doZ2ZlZWVkZGRkZGVmZmdoaGhqa2xtbm5ydHZ0dHh4d3h7ent9gYaDfn18fH19fn18fXt/fn18enVzcW9wbW5wbm1sa2xtbm9xcG9wbGlqa2ZmZmdoZGJiYmNhYGBiY2NhYF9fXl5cWldUUlBQT1BQTk1NTExNS0pISEpKSUlHR0dEQUFAQD8/Pj4+PT09PT4+PDs6OTg3NzY3ODg4ODk4ODo6PDw/Pj9BQEBAQEBCQUJCQ0NCQ0JCQUFBQD8/PDs7Ojo5OTk4ODk6Ozw8PDw7Ozw9Pj8/QEFBQUNFSEpMUFNVV1lbXWBjZmlweXZ5goJ6dXV0cnFwbmpnZmRiYF9dXFtaWFZTUlBPTktLSklIRUVGRkRERkhJRkNAOzg4OTk5OTs+ODg5ODo9PTo5ODs+Pzk7OTc7PDs7QT1AQ0I+QT4/QUNEREVFRkhLTE1OUFFUV1hbXl9gYWBhY2RlZWZnZ2hoaGlqamttbW1tbW1tbWxsbG1ra2trbGtra2loaGhpaWdnaGhpaWtsbm9wcXNzdnh4enl4eXl6ent9f4WGhoeHhISGhoWDhIWGiYaIioV/fnp2dXJycnVzdXZ3eHJxcnJwcHFwbnBwbm5ubW1wbmtrb2tpaGpqamhnZWRjYmJfWFZUUlJRUFBRUU9NS0pJSkpJSUlIRkVEQj89PDw9PT0/Pz4+PT09RD5AOzk3Njc4ODc3OTk4Ojo6Ozw8PDs+Pj9AQD9AQEBAQEFBQEA/P0BAPz48PDg4Nzg4ODY1NzY1NjY4OTs7Ozs7PDs8PT4/Pj4+P0BBS01OT1FTVVdbZGRnaW5ydnd1dnZ1dHNvcGdiX15dW1taV1hbVlBOTUxKSkxKRkI+PT89PDw6OTg3NTQ0MjExMzQ1ODk4Nzc3NzY2NTU1Njc2NTU1NDQzNzg3OTs5OTs+PT0+QkdEQ0RFSElLS1BRVFNXWFxfYWNlZmhqamtrbGxtbm9vcHBxcXFycnJzcnJzc3Rzc3RycnNzcnJyc3Fwb25tbW1tbGxsa2ttbm5ydXV0dnh8gH+Cfn58fX+Cg4aNkpKSkZCQkZKPjoyNkZGRkZCOjI2Ih4OCfIB/fX98hHyNhIKEgHl5d3d4dXZ1dnh3d3l2dXd7dHJxcnJvc3h3dGxka3FzbmFcW1hVU1JSU1JQTk1SUk1LSUdGRkVDQT89PT48Ozs+Pj07OTs7PTw6NzU0MzI1NDY3ODc6Ojw7PDw8PDs7PDw9PT4+QD49PT8/Pj07OTg4Nzo6OTk3NjQyMzQ2NjY3Nzk6Ozo6Ojo5Ojs+Pj0+QEFAQkNGR01MTlJWWl5hZWlsbnV0c3NzdXVvbG5nXltZV1tXUE1LSURCQkE/Pj08Ojo6Ojk4NjU0MzEwLy4uLS0uLS0tLi8xMzU1NDU2NTU0MzIxMTEyMjQyMzU0NTc7QEVCQUQ/RUFFSEpKUE1NT09RUllbWVxfY2ZnaWtsbXBycXJ0dnZ3d3Z2dXd4eXt8ent7e3t7fHt7e3x8fH18e3p5d3VzcnJxcXBwcXFwcHF0c3V4fH6AhIaGg4WMioiIi42QlZiWmZucnqCjpaeonZ2cnJuZl5KQkIyLjI2Njo+KiYiFhIaGg4WDg4SFhISGh4eGhYWFh4iHhYODhYiJhH97eHZzb2tnZGJgXl1dXFxYV1dWU1JRT05MSklHSEdGRUZEQUFBQ0E9Pz46OTk5ODk6ODY1NTExMjQ2Njc5Nzc4OTk5OkFFRUA+PTw7Ojo8Ozs7Ojo6Ozo5OTo8ODk3Njc4NzY2NjY2Njc4OTo7PDw8PD0+QEJERkZGRkVGSUlLTlFUV1tfZGhrbnBvbXFwbWpoZWJfXVpXVVNPS0hFQkE9PDo5OTk4NjQzMzIxMDAzNjUwLSwqLCkoJiQkJScoKiwtLi8xMjMyMjExMDEwLy8xLzE0Njc5Ojs9RkhHSERHSUZLS01OUFRVVldcXmBkaWlrcHFzc3R1d3l6e3x8fX+AgIGCgoOBgICBgoOEhISFhoiHiIiGhIWFhYSCf317enl3d3Z3dnd4eHt9foSFiYmNjpKUk5SWmJmYmpudnqCmo6anqKqop6mnpaSioZ2Zl5aQj5CVlZSVlZOQj4+Tk5GVlZyZm5qbmpmZmJmXlpeWk5acm5WTk5GNiIaCgH57d3VybmttZ2FlZGFcWVtZVFFQTk1MSklKR0dFREI/PTs5OTg3ODc2NjY2NTc3Njo3NzU0NDQzMjI0NTMzNTk4OjxMSEQ9Ozs6Ojw8Ozo5ODg4Nzo8OzY1NDQ2Nzc3Nzc3ODg5OTo7PD09Pz9ERkZFR0dHSElKS0xPUlVXWV5hZWhsbm9vbGttbWpnZmBfXV1XWFZQTEhEQD87ODY0MzIyMC8vLSspKCgnJycmJSUkIiAfHh0cHR8fICEjJSgqLC4tLzAxMTAvLy4uLy8vMDI0OEBHRERGRUdHSUtMTlBTVFRXWFpeYmRmZ2tvdXZ3eXp7fX+Bg4aEhYeIiomJiYmKi4mJiouMjI2OjY6Pjo+OjpCQkZGPkJCMiomHhoSBgIGAgH+BhISKjZGSk5WXmpmanKGfoaKjqKirqrCurq+ysK+wsLCurqWipJ+cm5yloqWkoqKhoKCipKiop6anpaSioaCdm5qZmpqamZmcqKWelZWUko2KhoSIlpiRhnt4dXFqZWZmXFtYVlVUU1hVUlFRUlFMSUVBQT46ODY2NDU1Njc3NzY0NjY2NjYzMjIzMzMxMTMyMjEyQ1RUU1NSUUtFPz09PDs7Ozo6Ojo7ODcyMjIyNTU2Nzc3Nzg5OTo7PD0+PkBBRUVERUZGREJCQkRHSk5TVlphZWhqbm5wcG1qaWhnZGNfXFtZV1ZWUU9EPTs5NzUxLiwrKSgnJiUkIyMlKikjHyAiIiIhIB0bGh0cHh8fISIlJScpLS8wMC4vLy4uLy4uLjExMzY5PD9DRUZKSktOU1RWWV1aW2FiY2VpbG9wc4WGiIKEgoaJi42Rj5CRkpaVk5WUlJOUlpaXmJeXmpeWlZWWlpeYmJqbnZiWlZSSkZGRkJCQjo2PkZCUk5STlJaYm5qYoqGeoaWrwcjBt6+trq+ys728vb+/vbu6uLa0tLKxtLSxrLCtra2rqqimpaOhnp2dm5ubmpmXlpWUlJOVlZWWlpiXlpaWlpaWkY+PjYmEfnt6dW5nY2FgXmBZV1ZVV1pgXlpXU01KR0NBQz06OTg4NjY2My8uLi4wMTM1NzY1MzMyMTM0Nzc3NTM1Njg5Ojw+QD9AQD9AQEFAPz46ODU0NjQ0NDQ1NjY3NzY2Nzg7Ojo7PT5AQUNEQ0NCPjw6PDs9QkVKTVFVXGFkZWZmaGprbW1kYmBfXFlXVVdZVUc8Ojg1MjAtKicmJCMiIB8eHB0cGxkYGBYVFhUWFhMSExMUFhcYGhwfIyQjJSYoLDAxMjExMjExMjAxMTgzNzo/Q0hKTFBUVVRWVlhdYGZqZmttb3J2enx+gIKGiY2QkpWZm5ufnZ6enZuanaKfoKCgoaOjp6OioaGfoKCjoZ+dnZual5SVlJOUlJKRkpGSjo6NjY6OkZSUlZiYmpqen56hpaiqsLa3r7CvsbW5vsLGyMfGxcPBv726u727ubW1tq+qp6ahoJ2amZeWlJORkZCQk4+NjI6Pjo+RkZOTk5WWlZWUk5OUk5OQi4SCf3l1cW1qZ2RlY2FfX19eYl5fXFxWUVBLRkNBPTo7PDs6NTEsLC0yNTM2OTw+Q0U6Ozo5Ojo7Oz0+Pz4+QEJARkJDREREREJAPz48OTg2Nj0+QDs6Ojw6OTY1NDQ2NzY3PTs8Pz5APz8/Pj06ODc2NzxCRUdMU1hbW11gX2RxfHlzZ2BdWlhXVVJORkM/Ozg0MS8tKSYkISAfHR0dGxkYFxUTExIQEBAPEBAQEBIQERMTFxgbGxwfIycrLDEyMzQ2ODc5OjY1Njc4NzlBP0VMUFFSVVZXV1pbXlxlamlucXV5e3yAhIeJi5CUlpieo6aoqKmqq6uqqamrq6qqqq2tr7CxsbCvsLK3q6eko6GgnZqXlJOTk5OTlJWNi4mJiYmKi4+RkpKVl5iYnpqZnKSkqKqtr7Kxtbi7v8TGyM3NysXDwsTFy8nIw724ta+opaCalZOPko2KiYmIiIiHh4eIiIeIiIiJioyPjo+QkpSUk5GRlZWWl5WSkY2Gg4F9eXl2dnBwbWxqaWhlYV9cW1hVU09MSk5FQ0NERUNCPjs8PD0/QEFBQEJCQ0FCQUVERUVGSEVFQ0NDQ0NERUVFREVFRkNBP0A9PT1BQUJCQEA/Pz08Ojg2NDIyNjQ0NT06PDk5OTk5OTg4ODc6PkRITlJVV1hbXF9fYWJubWZeXFpYVVNQS0dEQTs5NjIuKiglIyEgHRoYFxYXFhUUExITFBMTExEODg4ODxAQEhMWGRscHiIkJiksLTEzNDY4OTo5Ozw7PUJGRENETFRSUlVaXmBeYWRjZmtwe3p8hIaDh4mNj5adnaSorLGztbW2tre2t7i2tra2t7i5uru8u7y8ubm0s6+rqKWhn52cmpmbm5aSkI+Ni4mGhoWFhoiJio2RkpOXm5iYn56kpKaoq66xtLi7vL+/wL+/wcLBv8K9vLu7t7SxqqWjm5OUkIyJiYmJiYmJiYmLiYqNk5iPiYeIiIqJjIyOk5WTlZaYmpydnZ2dnJuYko+JhIF+fHt8end1dHNvbmtpZ2VhXltWUU5NS0pKS0pISUlHSEdGSEVEQkNESEhKSkxJTEtLTFRPS0pJSEhHRkZEQ0RIQ0JDQkJCQkJBRENDQkFAPz49PTw8Ozs6ODc2NjY1NTU0MzIzMzU3ODk5PD9ER0pPU1RZXl9hXVxeXFxeXVlXVFJPTUxJRUE+PDo0LSgkIR8hHx0aFxYaGBYTExQUFBYVExISExMTFBUUFBUYGx0eHiEjIiQmKSwuMDY2Nzk8PkBDRkxKS1JVVFdaW2JhY2ducXZ5e32BgoGEiIuOkZOYmZudo6uyubzAwsPDwb28vbu5ubi3t7m4ubq4ube2t7W0sayoqKWgoJ+eoKScmJWPjIuHg4WDhIWFhYSCgYKFhYiLkJeYmpucnJ2foaKkp66urrCwsLK0tbe1tbOzsrCurKijoZ2Yk46LiomJiYyKhoWFh4eIiYiGhoeHh4eHh4eJi4uNj5CSlJSWl5eXmpydnqGgnJeUlJKPiomFgoB9fX99enZycGxqZ2ZjXllWVVdVVlFRT01OTExLSkpISUlMTU5QTlNfU1lTT09QTk1LSklHRkZFREVEQ0NDQkNDQ0VFQ0FBQUBAPj49PTo5ODY0MzAvLjAwLy4tLi4vMC8xMTAyNTk8QEVIS09SVFdgXV1bWlteWldVVlJRUE9PUEZEPTo6Ny8pKCcmIR4cGxoZFxgYGRobHBoaGhsdHR8hIiAgISEhIyQnJCQkJCUlJicpLTA0NDc6P0RJU1RaWFtdZGBgYmVobm5wdICMlaeyqp2Ni4+Tlpqfpauvsre9wsbJy8zMysjHxMK/u7m3tbewr6+urq+wsrKxraqopKGfnpuamZiYmJaUl5+hoJSFhYWDgoCAfXx9f4CEiY2RlJWUlpWWl5udnp+goqSho6alpqSgnZyeoaWkoJ2ampmUioWBf4F6e4KFhoSEhYaGh4iKh4aGhoeIiImKi42NjpCSl5iZm5yenqKkp6iop6WjoaScl5SVjpCJiIqIh42EeXdzcnRzcGhjYV5cXFpaXFhYWVpXV1ZWVlZVW1ZVV1dYWFVTUlJQUE5MSklJSEtIRkVEQ0JCQUBAQUBCREJAP0A/Pj4/Pjo6NjQxLi4tLCstKigoKCcpKSkpKSosLjg2ODk+QkpOUVRTV1ZXVldVUlFPUVFSUlBQTkpHQ0A6NjIvLCsoKCUjIR8fHh0cHR0cHB0eICIjIyMjJyksLiwuLzAyMDAwMC4sKyssLS8xMzU5P0VMT1VaXWFjZWdqbXBxc3J1eXx8gIOHioeIjpKXnJ6kp7K6v8LGycvO0NTU0c7LxsG8v7mysLC1ta+srKurrK2tqKalpKKfnJqYlpeTkpCPkI6JhoWIhYaCgYB+fHx9fX5/gISHiYqLi4uNjpCQkJKTk5KQj5GTl5KNioeEhYWNkI6TkpiHg3x6dHRxcHJ1d3d6fICChYKDgoODgoKFjJibmpqXjJCSlJWXmpufoaSlprO9u7Wmrqifn5+goaKfnJqYlZGPi4iEgYCGgHx4c25qamdmZ2xpZmhlZGNkZGNnaGRkY2RgXFpYVlZXVlNRUE9NTkpKSkdDQkJBPz8/Pz8/QkA/QD8+PTw7ODg3NDIxMS0rKikmJiUkJiUlJSMlJicqLCwtMDU4Oj1BTUhNUVRZXlxQT09OTk9PU1FRWFNMR0ZEQDs4NTMvLiwqKSgoKCYkIiMlJSYmJysqKiosLC0uMzc9PT5AP0BCQT9AQDw7Ojg6Oj1BR0tQVlxjZWhpaW1xc3V6fIB/gIOFh4uOkpWVlZacnqipsra9xMnN0NPW2NnY19TQysW8t7Swr6ytrq6tqqmnpqalpKOhn52cmpeWk5KRj4yJiIeIhIB+fnp7e3h4eHh6e3p7fH19f4CDhIOEhIWFh4aFh4eGhoeFiYyKh4V9eHp2eHl8fX99fHh7eHFpaG50eHl3b3Zxdnp3fnl7fn1/gIGEhYiLjpCSk5WXmZmbn6Ojpaeqqqeur6akoKCioqOlpqWlpqWko6Kin5iWk4+LhoWDg4B8e3l5eHd3hHl3dnZzcW5ubW1paGVhXV1dWVZXVlJQUVBPTUtHRkZGREJCQD9BQUFAQERBPj49Ozg2NDIxLywrKSknJiYlJScnJiUlJSYnKi0vMjI0Njk9REFDSE9VVFtXTUtLS0pPTVBOUFNMSklKRkVFRkc5NzY1NDgzMTEyMDAvLy8wMTIzNTk6Oz4/QEREREVHSElKS0xLTFBNTk9OUVRSUVVYXmJmaWttbnBzdXh6foaLjouNj5OYmqOhpKWkqqyus7i8xsrS3unz7evn4t3VycG8trKtq6qtrKuopaKgnZyampmYmJmXlpaRjY2MioyJhYKBgX99endzb25qamtvcXN1d3h5enp6eXl6enl6fXp6ent6end3dnNzcG1qaWpoZ2ZmZmpnbmxsbGloZ2lseX13a2twb3F0dXV1d3p9fX5/gIKGh4uOjY6Ul5qam52in5yenZydoJuZnJ+jpKerqq6yuLSop6eio6arp6KempeQjIuNi4uNjZuXkJSXkIeEf316eHV0cm1qa2VhX1xaW1paWllYVk1LSklGR0RDQkNERUVFRERFRENCPzw8OTkzMC4tLSosKyYlJSUmJycpKSsvMDIwMDExMjI0ODpFS09TVlVTWVhERERLUVVSUlFRUFFST1BMTU1FRUM/Pj48PDw7PDw8PDs7Pzw7PD9AQkNERUZJSkxOTlBQU1NSU1RVVVVXWVpcYWRkZmhwcXJyc3Z6gH+ChYSKjI6SlZuorKutq6uwsLi4ubzCyNDU2uTg4ODe29TOyL63s7Gsrqmqp6OoqailoJeUkI6OjIyJiIaFg4OAfn18e3p5enx5eHZ1c3Fvb29vb21zcHFxcnJycW9ub3BvcHBwb29ubWxramdlYl5cWllXWVZTVFhYWlpcX2FhX15fX2JkaG1rbW9vcHFzdnh7hIeJjI6SlJSVk5OUk5KRjYaGiYeIjI2RkpuZlpianZ2fpKGmraqtpqWqpqWoqaanp6mqqaenqa2npqWlp5+clpWTko+NiYWFgXt2cnBsaWtnYl5cVU5SVlNRTktJR0hHR0hKSkpJSEhGS0lHREA8Ojg3NTMyLy8sLCgoKyopKSksLC4qKissLC4wMzIzMTQxMDAvMDI0ODs8PTw/Q0pLUFNWVVRXVFRUU1JQT05MSUhFRktHQ0JCQkRHRUFCRkJERkhHSEpMT1BSVFZXWVpbXV1fYWJmZ2plaWptcHh4eXt8foCDiYuIi4yNj5CUl5iaoKyzubu9v77Aw8bFyMzO0s/Oy8nMwr+7urWyrqyqp6Wjnpybl5SRj4yIg358e3t6eXx8fXh2dXRzcG9vbm5wdHV2cm9ubGxrbGtqa2pqamlpampoamhmZ2ZmZGRkYmFeWVdTUFFRVE5KSEpLUE5JS0hJU1FRTlBUWVpfZWtubGxucXJ1dHd5fIB6e4GEiH18enl3eHN5hoR+fn13e3yBf4F/goWHjJOQlJeWmJWam5+foqOfoaSoq6+ytrm8v8O8uLS1tbS0tLGvrq2op52YjoaBe3x5dnJyb2tpX2JcWVdeY1ZWXVZXWVtYWFdWVVNRTlZSUExJR0hFQj47OTc2NjQzMTMvLy8wMDE3OC4vLzAyMTAwMTI2NDY1NTU3Oz5CRkhGSU1RVFdZWFxdW1xdX11cXFpVU1JSUE5KSklJSkdFQkNDRUZISk1PUFFSU1ZXWFtdX2JjZWdpa2tvcHBydHh5e36AgoKBgYGFiIqKjI6Sj5KSlZeZnqmyucDCw8LAw8HBwcK9u726uL61tLKxsqyoo56amZGOkIyMiYiHhYJ9fHl1dHJua2pqaWdmY2NjYmFhYWFhYmFiYmJjZ2ptbWlnZGNkYWBfYF9eXl5eXVtaWVhZWFdVUlFRS0pFQ0NCRENCQ0NFRkFBQkRERENCRElNU1VZW19iZ2poaGtpaGtpamtpaWxpZ2ZkYmFeYF9fX2JlaG93dnZ3gomHgYSKioiMiouPk5SXmJiUn6KjqKy5wcPEx8vNz8/Nzc7N0MvHwr68uLGqoZyXlI+Lh4OAfXl2c3J6bWtvdHFpZ2ZlaWdrdXJpYl9cW1hjYFxYWVJRT0xJRkRESUU/PTw+ODk5OTg3OTlJPTo3OTo+PDo6QDg6Oz09QENISUxOT1JTVFdgYGdkZGZmZ2ZnZ2VjYWFhYGBfXltYVlhWVVVWWVpaWlxaWllbXWBjZWVmZmhra21vcXh2eHl7foGCg4WIi46QkZOTk5STk5GRj46OkpedpKu1wL2/vL2/u7m1s7Oup6WqqaCjn5qblpWTkpCNioeEhH17ent8gYqNg350bGptamVjX15bWFhXV1RUVldUVlZeXF1bWllaW11gX15dXF1cXFtaWFZUVFVTUVBPT05OVFFGQ0E+PT5CQT89OT86ODk8OTk5Oj09REpWXF9XUFFRVFZeZGh6d29damVYW2RkXldUVFVRUVNSU1ZXWVteXF5dX2Rsb290enqAfYOBg4OGjY2Ql5Sbn6Kutru7v8LGx8vN0NPW19ja2dTSzcrIxr22sa6qpZ+ak42IhYWDg4KDgX5/g4KAfn17e3t9dXFubWllcWxnZWFdWldWTUxNSUpHR0lEQ0RCQEBAQUFCQUJDRUJEREVEQ0REQ0ZIS05QUVVXWldYXGBjZmVmaWxucnNxcXFxcW1tbnBvbm1samdnZ2ZnZmZkZGNiYmJjZGZoam1wc3RzdXd3d3l8f4KEiImJi4yPlJaYmpiYl5WUlJaXnZiVmZqhpqqus7Swra6qqqepqqSgnJyTkI6Mi42HhYGChIGBgYB+fnt4d3Z2go2PkZKRjIR4dG9jXFpWUlBQT05PUlJZXFxZXFxcWlteWVdaWlpYV1hYVVJNR0M/Pjw8PUBERkhHRUFAPzo5OTc3Njg3Mzc2NjU5NTEyMDZBPkBCSk1PT09PTU1OUVRVVVRUU1BRSkhISEpNTk1LSUlLS05TWFVkYV1dbXJncHRjY2lsaG1uc35/fYCEi4uSl5ykpqmwtrW3ubu+xsjL0Nbd3dzg5N/i29bQzcbCv7u3sq+sqaWinp2cmpqXlpeWlZiWkI6MjImFf3p4dn97dnNxcWhlZGRgW1lVU1NSVlZUUlRTU1RTUlRYVlJSUlJVU1VWVVNUUlZXWlxeYWRna2xvbnBxc3N4eXx7eHl8foKAfHp6eXx7fHx8fX5/fX58fHl2dHN0cnN0d3Z4eHl7fX+BhIaKjJCRk5SYlZWVlpeZnJ2dnJuclZKRkZCRlZedo6WmpqSinqKgj4uFg4ODg4OCg4F8eoCIj4+NjYuIiIqIfn15dXRycXFyhI+Bc29raGtmXlxZV1BOTk5OTUtKSk1KTFBSUVJRUVJSU1RVWFRVUU1IQz87OTY0MjIzODo+RTw5NjQyMTAwMDE1MzwyMC4zNzY+SU9YYV5cV1BISkxQVFJUYF9eTEtKSUhHR0VEQ0RDQURFREREQkVHRUdKTVBUUlNUVlZYWFteXWVgYGdlZWlucHN3fIGKkZqeoKOmqaqutb27wsrPzM/R1dbY19jW09HT0M7Iw763srGwrrSysKyrq6ysq6mmoZ2bmpqYlZKNioSVkY2Ig4GAeHVycW9xcm9xa2lpa2xpaHFvbG5vdnZycG5ubWpoYV9dXF1eYGFkZmltcXZ6e319f4OEh4iMjI6RkJKRjYuJiYiJjYyOj5CRkpKQjYuJh4WDgYGAgH19gISFiIiLjZGTlJaWl5uepKKcmZmZm5ydnp+blZCNioiHh4qOjo+Ri4iGhYaCgoCCfHZzcm5ramtsf42RlZugoZ2al5SNhX56dnRwbmxqaGdkY2NfXFlVUlBRVE5NT0tKR0VGQkBBQ0RERUZHSEhKTk5PTk5OT09NSUVCPjs4NjU1NjY3ODc2MzEyLjAsJiQkJigoKS8wMTIwNTg9QkZHRUJCQkZFSkpMT0lFREhNTkpFQz8/PTw+Pj5AP0FCQ0RCQkRGSEdHSElKS01OT09PUFJTVVNUVVhdZGZmamxuc3mFi5GXmZmcn6Omqayws7m9wsXFxcrIx8nJzc3IxMC8u7m3vLq8vcHDwsHCvrq5t7W0saytpqSinpuYrKytq6mopqaioJ6dn52cnJuYj4uHhISBgH+EgH9+gIGCg4OBeHZ3bmpqbWxtb3Z6foSIiouIh4qPlJqiqqOhoKGhoZ6cnJucnJ2cnZ6en5+enp2enJuampeVlJOTk5OTk5OTkpaWlpWWl5WWlpeVlZWVlJOTlJWTj42Hg395eHd2d3t7d3ZzeXxxcGtrb25raGRjY2JiaXOCh4qNkI6Lh4WDgHx6dXFua2dlY2JiX15dXFlWVFJSUVBOTEtKTUpIRkNERkJCQEBBQD8/QUBDQkNFR0hHR0dGRkRDPz07OTk4NjMyMTExLi0sKiUkJiYnKCwtLjE4Nzk5PD0+PT47ODc5ODk4ODk4ODo5Ojo8Ozs5Ojw8PDw8PT4+Pz08PkA/Pz9AQEFERUREREVGR0lKTE1PUVRXWVtdXmNobW94eoB/hYKEiYuNj5iYlpmjoaior7SysbKztbi7u7q6ubu9vr7BxcXHys3Q2s7GxcTDv7y5t7Sxr62srL28u7m3ta+rqKWioZ+fn52dnp6dm5mWk4yKiYmJjYuOjpGSkZCSlZSSj4qMi4+Ump+jqKusq6usr7CxvcC6s7KysrSzsa2qqqyyvsiyrKuoo6GenJycm5ubmZaWlpaXlZSVl5KRkJCPjo2LioqKiIuEgoWFhISEhIN/fnl2dG1samlxcnVxaWdjZ2VkZWViYV9eY2pgXVxtcXR2dXZ3eHl5d3VycG5raGViXl1bWFZVVFZUU1JSUE9OTU1MTExPUk9NS0lGR0RCS05PTlBQSUlIRUVFRUREQkE/Pz49OTg3NjY3NzU1NDExLy0sLTM7Q0RCQTIzOTY6OzY1NDQyMzEyMjExLi4wMTEvMTIzNDg5Ojs6OTs6PDo5OTk5OTk7PTo6Ozs7Ozw8PD4/QEJDREVHSUpKTU9RUlRXW11hZGVobG1ucXV4dHZ1d3h7fX+AgoiMjZCTl52hpKeqrK+xtri8vb/BwcDBv7++vsC+vr2+v729vby8vb3HzMW8vLWwr6imop+cnJmZmp6fn6GioZ6cmpmZlZeVlpWYoKatsba5wMLCw8XGxcXGxsTFwL+/vsDBw8PExcPCwsLExMC9vb28u7q4s66rpJ2YlZOSlpSPiYqJiYqKiYmHh4iMiYeGhYaEgn97eHZzb21sbGxub29vbWtpaGhlYWBkYFtaXFxWWVlZXl1ZWldcW1xgX11fW1tfX19gY2NkZWZpZGNjZWJhYl1bWllXV1ZVV1VUU1JRUVBQUFFTUVJSUVBOTUxLSUlMTU5RUU9RTElHQ0JFR0VFRUVDQkFCPz8+PTs4NjEvMTg1MjE0Nzo+Pz45Ojo6Ozk4ODg5Njc0NDMzMTAwMTEyMzQ1Nzc6OTk5ODg3ODc2NzY2NTU0MzUzMzQ0NTc5Ojw4OTk5Ojw9P0NEREVHS0xOT1FSUlRVVldZWVteYGRlZWhqbGxsbnN0dHV6fHuAg4mPl5mfnqCkpqmtsLGxsbGys7WytLa4ubzAwcDBw8bJvr28u7e2tLOxr62sqqmpqKipqqqrqqmmo6Kgop+krKiprLe/v8PKz9PX3ODh4eDf2dXNxcC+vr6+v8THyszRzcnIx8XBwL26t7Wyr6uloJqXkpGLh4aFgoODgIB/fXx7enp4dnZ2d3h2dXRycG9tbm1qZ2ZjY2NiYWFfX1xeX1taWFdUU1RQTEpJSUpMTlJUVldWXF5fYGBfW1lYVlZXWFlaW19eXl9fXFlYV1VWVlVWV1ZWVVZVVVZWVVRUU1NTU1NUVVVWVVRTUlJTVVdWWlZXWVxdYF9eXU5MRklISlBJRkJCPTo5Nzg4NzY1NjY3ODk5OTk5PD4/QEE/PDw8Pj87Ojk4OTk+QTo6Ozk6OTk4ODc2NjU1NDQ1NTQzMzIyMTExMjM0NTc6ODc3ODc4OTo7PT5BQUFEQkNFREVHSUpNT1JSVVZVVllaXVxgX2BjZGVpaWtvc3d6fYCGjYqOj5KUmpygoaCipKamqKmpq66vsLK1uLu8vg=='):'';
    function bennuHeightSample(x,z){
      // Tangent grid sampled at 2 m. These are levels along the local up
      // axis in metres from the body centre. The source is coarser.
      const u=clamp(28+x*.5,0,56),v=clamp(28+z*.5,0,56);
      const i=Math.min(55,Math.floor(u)),j=Math.min(55,Math.floor(v));
      const p=57*j+i;
      return 217+.1*lerp(lerp(bennuField.charCodeAt(p),bennuField.charCodeAt(p+1),u-i),
        lerp(bennuField.charCodeAt(p+57),bennuField.charCodeAt(p+58),u-i),v-j);
    }
    const bennuOrigin=bennu?bennuHeightSample(0,0):0;
    function heightAt(x, z, detail) {
      if(remote){
        const r=Math.hypot(x,z);
        if(coreWorld){
          // Exact sphere sag in the local tangent frame. Guard the square
          // root so an unusually small catalog radius stays finite.
          const radial=Math.min(r,radiusMetres);
          const curvature=-radial*radial/
            (radiusMetres+Math.sqrt(Math.max(0,(radiusMetres-radial)*(radiusMetres+radial))));
          const landing=smoothRamp((Math.hypot(x-shipAt.x,z-shipAt.z)-4.35)/1.8);
          return landing*(geology.heightAt(x,z,detail)+curvature);
        }
        // Preserve the safe landing area and the first leg to the seam.
        // Beyond it, layer simulated sub-grid rubble on measured relief.
        const shape=bennu?(bennuHeightSample(x,z)-bennuOrigin):0;
        const landing=smoothRamp((Math.hypot(x-shipAt.x,z-shipAt.z)-4.35)/1.8);
        const rim=icy?smoothRamp((r-18)/58)*(4+5*geologyNoise(x,z,.036,731)):0;
        return landing*(geology.heightAt(x,z)+shape*smoothRamp((r-10)/18)+rim);
      }
      const broad = 0.24 * Math.sin(x * 0.115 + z * 0.07) + 0.18 * Math.cos(z * 0.14 - x * 0.08);
      const ripples = 0.105 * Math.sin(x * 0.33 + z * 0.21) + 0.07 * Math.cos(z * 0.38 - x * 0.31);
      const ridge = 0.22 * Math.max(0, Math.sin(x * 0.068 + z * 0.12) - 0.38);
      const crater = Math.hypot(x - deposit.x, z - deposit.z);
      // Blend a small level landing pad into the sampled relief. The apron,
      // dust, rock field and scenery beyond the strip are game elements.
      const r=Math.hypot(x,z);
      const pad=broad+ripples+ridge-.12*Math.exp(-(crater*crater)/20);
      if (!isCinder) {
        if(r<=11) return pad*smoothRamp((Math.hypot(x-shipAt.x,z-shipAt.z)-4.35)/1.2);
        const beyond=Math.max(Math.abs(x+z)*Math.SQRT1_2-54,Math.abs(x-z)*Math.SQRT1_2-119);
        const extension=smoothRamp(beyond/48)*(12+geologyNoise(x,z,.025,74)*8+geologyNoise(x,z,.077,87)*3);
        return pad*(1-.83*smoothRamp((r-11)/18))+smoothRamp((r-11)/11)*(galeHeight(x,z)+extension);
      }
      const field = cinderFieldAt(x, z);
      if(r<=11) return pad*smoothRamp((Math.hypot(x-shipAt.x,z-shipAt.z)-4.35)/1.2) + field.relief;
      const beyond=Math.max(Math.abs(x+z)*Math.SQRT1_2-54,Math.abs(x-z)*Math.SQRT1_2-119);
      const extension=smoothRamp(beyond/48)*(12+geologyNoise(x,z,.025,74)*8+geologyNoise(x,z,.077,87)*3);
      return pad*(1-.83*smoothRamp((r-11)/18))+smoothRamp((r-11)/11)*(galeHeight(x,z)+extension)+field.relief;
    }


    // A compact tile carries only close-range abrasion and broken wind ripples.
    // The larger mineral beds are sampled from world coordinates below, so they
    // do not repeat with this texture.
    function windTile() {
      const sine = new Float32Array(256);
      for (let i = 0; i < 256; i++) sine[i] = Math.sin(i * Math.PI / 128);
      const ripples = new Float32Array(256 * 256);
      for (let y = 0; y < 256; y++) {
        for (let x = 0; x < 256; x++) {
          const bendA = sine[(2 * x + 3 * y) & 255];
          const bendB = sine[(4 * x - y) & 255];
          const bend = 96 * bendA + 34 * bendB;
          const phase = (19 * y + 7 * x + Math.round(bend)) & 255;
          const exposure = clamp(.62 + .42 * (.6 * bendA + .4 * bendB), .08, 1);
          ripples[256 * y + x] = exposure * (sine[phase] + .22 * sine[(2 * phase + 29) & 255]);
        }
      }
      return ripples;
    }

    // NASA/JPL-Caltech/MSSS PIA23139. read-curiosity.c extracts high-frequency
    // brightness from loose regolith. The mapping, relief and roughness here
    // are simulated. The separate, registered HiRISE data still drive the mesh.
    function makeRegolith(ripples) {
      const source=remote?null:atob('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nFSIiIiH21p2mIiIZ2W5aYl4RlVSmamJiHmHaVeGmSYBYqmqqauqqmiYmZmZmaiKiJmpq6p5d3dVqJqaiXhVZnY1RIaoioiZiXeJmHiGiImYqqqqmrqayt3dq5qIiZfL3Hipmoh3iKp3ucx7VpXM3ayZull1eIiZmamqeHdnlok1Y5iZeJeqWIaYiGdmZXoRMnWJiTWXupp5d4Zod4epurq7u7uru6qZmZmZmZmZqrp6qaqJqal5VVSpmZuIZpiJiGeIV7mrmLurmqmaqZmGiKm6qqq7u5nbrLuqu6qrh8q9ZpiZmaq6q3eZqYtGlbqsdpiriZmHeLjNzIt2qZp4ZoiYmXiIeHd3mYl4d4doZXdVRVR3ZnaoeHh2d4eIeKiqy7u7u5qqmYmZiZiJqYmZuXi5qpmJeGdlNWV3VWZVqYmJUniImYmYqqqrmZmriYeHiZm5iblpiKqZmMu9qayYuXtWdmZ2qbubmImqqzN1iEZkZHmoepaKuZmaqsvMeoaZmYmIiJqoioiIiHeHmHiYmXh4d3eYqnhnd4d4d4eIqaq6vJuZmKqIiIiZqYmYaWaomoipmYl3ZlZVZYh4Z4d5ZYhnh5iJiYeZuquqmZmpu4mJmJlop1lldoiXqqqpvLqqimZ2V3XLq2e4qatpdVhEZHhDdoiIqZmJh5jK/99HdYiZeJm6ipiJiIipiXeIl4mIiJiZiMmsZmd4h4ip276Jqbq7qomXiYiIeIaJmYioaLjNmXmHmYl3dnlnVJiIiIlnZ5d5d3Z4hsrdqryKmKm7iXhnd3gEc6n8z3d4d3e6uquJZ3d3qKuqZpiZq1h3ZlWHiIeZmaqqmYm5nHcmAABVhpmJqIyFmniXvLq8eJiJeHeImIh42otUd3iHeNr+752ZqpqZmYiImZmZh5ipmbpquLy6bHhmqIiIeJiZmZmpqnd4R2JXdGiV7XsgiFWoiamJeIh3hybG/u9JVHZlVJipq2hlV3Sqmbl5h5mpaWaIeJmZqaqamamJut1ZMwMAYJeJiKiqebibeKipu8qqmoiZd4iIeHhHRnSImJmYy7vL75yZmamaiJiZmaqJqKqZqnipqap5d2WIZohWhqiIiLh6dpiJmYmIdqa+SEEkYpmZqZqZR2V3eNl9AQAwZmVmdpireHdHVJipqnh3qploh5mZqrurqop1mIipm2aZeVOpmXmImFiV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qpm6q6qZygYwiIiYiZiZiZmZu3mZI4eXqZmZmYmImZmJuKzLzJq6quzem5mZiHhndgMAAIKIiIiImXmIZ4d4eHeIh3p2qbureWaIh3iYiGeXiYiIh5i6rImId5l4iJl3qap4h4iId3eImZmYiYiZiZmYiIh3V4Z3eHeHiYiIiGeYqsyId3c4ADCYqYqYmcmcqMuth1d2iJmZmZmZmYiamYeYq6uZmqmq7P/crJmqiYqnekaFmIiIeHZ3d4iZiZiIh3h3Zqi7qolmZ4iHiYiZmaqamYm47t+9qpmJqYiIiJiIeGZmh3eHiImZmJmJiLm7nGeHd3dnZoZ4iIiHiYqId3iHFVO4eWZnhqmZmol4ZZnJ3QdjdoiYmZmZmZqZmIqImKqsJQCEmWlHhN2amJqZiph4upuYiIiYiXiHiJmIiXd4h2eFu8yreYaZWaeZqZmqmZqamcuqrGh0mpiZiIl3mXeIeHiHiHeHeIiZmam7y+2tiJiZiZiZmYmaioeIiIiIiYd2h+prhZmqqpmZmYiIiJhpEnaIiImpuryZmZmpmoiYqpqINIipaCYCAECXmambiIiYmqm7irn8rJqYiJiId4mIdsqru6tZs5xYp5mqiamJmZm5bIVpAiB3iIiHiYeImImYiZiId4iIubyImZmJmIiomqmZmYmomZqJiIiYmZiIiKmpmSSXqauqqYipmpmJZ1V1mZiZubzcWYmIiNvvvLuaiYiqmeu8vTcSYoZ6l5t2qZmpmqmZeOrMvYiJiHiHmXi43ay6iRazaoaYmZmJiZh4d4eriUZDZXd3d4iHeHd4doiIh4iYzMz+fnF5ZkZFVYaYiYeJmJiYiam7mZmaqYmZqZl6p72ZqZmaiZl3mIl3d4epq4jJV4tieXiZ3dz//513mJn8///feHiHVjR1Z3aYqpmad3g11s2sZ4iHiJmIiMrNu6t2JLZqiIiJiIh4iHh3VkYydXd3Z3Z3iHd3iHaId4eIuc3dq0oAkmhnZlZ2d4iId4h4h4iYd6mZmZmYmamamYnKvYmZmImIiHfqrpiIiph5h3hkBgCEiJjd3d3+fWSHifr//ytymZp3h4mImam7mZmJd2eGeHh2eIeYipmZuom6u4gTk2l3iHiGeHeJiHhmVWeYiXd3iHeImZjLmnh3p9zNzKtXZ8i9iWd2iImomomImKmZmKloZneHinbKzZqJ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mXd3l5qFeJiZmZmZmamZqqqYmYmqmqq7qrrd7YsVAAAyhHio7M6qjGaYqqtnZnZnM0RlJTESMnV2iGdkh4hoh4iZiJmZFiB2mJqZmplWRIeoeFZGuKu6u5zJm8qbmZmqqrurZ2WXeXi4zaqJmZloRGR3d4iHd2ilvHmYiYeKmZlnZnemi3iYm6mamZmpeJiZWJZ4mama2px3l8u8iDVCVUOUzKvdy0p6d1WIZ1Z2dkd0d2ZWZURUh4hndoiJiHd3iIiIeHhnZYeYmZqaqldEiIWqinaqqqvtzkgVtsuau7ubmSZjiJeqmqmJiJiZqZqImYiIeGZ3qIp3aLrNmmeHV0RVZlR1qniIqpmJiaiaqplnqbqqeamKJEMRMYhWZNydhsnuq8zLaZlGRFZlZnd4NKeJZ1ZmZZhXl3iYiZmIh4eJh3dmdnaGq6qrmYmZR1SFq7xoua2Xe4ioJQIxt5qqy5u5SHN4hrqbNTOEmYeIiZl5qJmJqJrbzJtlmcvLm1VlRVR2RZW63N2siYiZuaq7qqq7mbusmKm4OTNDeDTG7s2q3tuLqZp4RTNlNmR3h2gymHiXm4iImViXqqqKiImIiHh3Z4aIiKerqpqZeahpZGbLq6maeqVZBTADMIjsvam8urt5dWmGyq13h6l4h4eZmXipqarLy93Nu4e6e3Z4VNlqVUSFzKrMvFh1qKuqucyqqno0c5tpheuLq9ztzbvMvLjOaiNDU2ZlZndmdmaYeHeId9zd3ru5mmaGmIl4h4h4ZnaZmaqLmKqZiKqJmHlURcmsy6ubqXcFMCOly/3Nqop2Z0VTh5qWi5abyruquruaqIiJd4i6mkhDp7uZmYiqiGdGU6iaaEUyI6epm6m5u4lnV0UjU3dpyZqn7u/e3O6MyatpJERUd2V3mWhmdpl4iGd179reu5mJViNzeHeIeHeHmbuJqniYeIeImYiIV0Mzx62qucyblzkyc8ubiLppd1VVNDNDqDQig6qr3LzLvJq5qmmIuaoWMjSWiamJuM5HRVKomSYCIDO3zaqJmIpnZlWFiGoRhGe2fXO73Krt7p26ifq/eWZmZXeIRnaIiGh2Z2Ttu8uraYiHZ4iJiHd3iLq7u5maeIiZqniYeKmJViOCzou4WZeqRzPZu6uaeDRUREQ0IjK2SGKIqWl3mJmJqMvcmru7eWanjHWYy6vMimcUhYmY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');
      // R = loose surface contrast. GB = simulated slopes along X and Z.
      // A = separate outcrop contrast. Two packed 256 by 128 patches from
      // the original 4700 by 2308 mosaic share one existing mip chain.
      const data=new Uint8Array(256*256*4);
      const tile=new Float32Array(256*256);
      function grain(i,offset){
        if(remote){
          // Procedural microrelief. Never use Martian image samples here.
          let h=Math.imul((i&32767)+offset+body,0x45d9f3b);
          h=Math.imul(h^(h>>>16),0x45d9f3b);
          return ((h>>>24)-128)*(icy?.028:.046);
        }
        return ((source.charCodeAt(offset+((i&32767)>>1))>>((i&1)*4))&15)-8;
      }
      for(let y=0;y<256;y++)for(let x=0;x<256;x++){
        const i=256*y+x, p=256*(y>>1)+x;
        const l=(y&1)?.5*(grain(p+256,0)+grain(p,0)):grain(p,0);
        const cliff=(y&1)?.5*(grain(p+256,16384)+grain(p,16384)):grain(p,16384);
        tile[i]=l+.64*ripples[i];
        data[4*i+3]=128+cliff*15;
      }
      for(let y=0;y<256;y++)for(let x=0;x<256;x++){
        const i=256*y+x, j=i*4;
        const dx=tile[256*y+((x-1)&255)]-tile[256*y+((x+1)&255)];
        const dz=tile[(i-256)&65535]-tile[(i+256)&65535];
        data[j]=clamp(127+tile[i]*14,0,255);
        data[j+1]=clamp(128+dx*6,0,255);
        data[j+2]=clamp(128+dz*6,0,255);
      }
      const map=texture(new T.DataTexture(data,256,256,T.RGBAFormat));
      map.wrapS=map.wrapT=T.RepeatWrapping;
      map.repeat.setScalar(terrainSize/regolithSpan);
      map.minFilter=T.LinearMipmapLinearFilter;
      map.magFilter=T.LinearFilter;
      map.generateMipmaps=true;
      map.anisotropy=Math.min(4,renderer.capabilities.getMaxAnisotropy());
      map.needsUpdate=true;
      return map;
    }

    function rockShellPoint(nx, ny, nz, seed) {
      const coarse = geologyNoise(nx + ny * 0.41, nz - ny * 0.34, 2.7, seed);
      const grain = geologyNoise(nx - ny * 0.27, nz + ny * 0.31, 6.8, seed + 19);
      const bedCoord = ny * 0.91 + nx * 0.13 - nz * 0.09;
      const bedWarp = geologyNoise(nx, nz, 1.5, seed + 7) * 2.5
        + geologyNoise(nx * 0.73 + ny * 0.19, nz * 0.79 - ny * 0.13, 3.6, seed + 89) * 1.25;
      const bedPhase = bedCoord * 14.2 + bedWarp;
      const bedding = Math.sin(bedPhase);
      const brokenBed = 0.20 + 0.80 * smoothRamp((geologyNoise(nx * 1.2 + ny * 0.17,
        nz * 1.1 - ny * 0.21, 2.6, seed + 97) + 0.18) / 0.82);
      const ledge = Math.pow(Math.max(0, 0.5 + 0.5 * Math.cos(bedPhase)), 6) * brokenBed;
      const spall = Math.pow(Math.max(0, 1 - Math.abs(geologyNoise(nx * 1.3 + ny * 0.19,
        nz * 1.1 - ny * 0.16, 4.7, seed + 29))), 7);
      const face=Math.max(Math.abs(nx*.92+ny*.16),Math.abs(ny+nz*.18),Math.abs(nz*.86-nx*.22));
      const radius = (.31+.69/Math.max(.58,face))*(1+coarse*.12+grain*.038
        + Math.tanh(bedding * 2.1) * .035 + ledge * .024 - spall * .026
        - Math.pow(Math.max(0,1-Math.abs(coarse+grain*.18)),9)*.026);
      return new T.Vector3(nx * radius + ny * 0.025, ny * radius * 0.72, nz * radius - ny * 0.018);
    }

    function softenRockNormals(g) {
      g.computeVertexNormals();
      if (g.index) return g;
      const pos = g.attributes.position, normal = g.attributes.normal;
      // Non-indexed triangles repeat the same corner. Resolve each
      // rounded position once and normalise its shared sum once.
      const sums = new Map(), corners = new Array(pos.count);
      function keyAt(i) { return pos.getX(i).toFixed(5) + ',' + pos.getY(i).toFixed(5) + ',' + pos.getZ(i).toFixed(5); }
      for (let i = 0; i < pos.count; i++) {
        const key = keyAt(i);
        let sum = sums.get(key);
        if (!sum) { sum = new T.Vector3(); sums.set(key, sum); }
        corners[i] = sum;
        sum.x += normal.getX(i); sum.y += normal.getY(i); sum.z += normal.getZ(i);
      }
      for (const sum of sums.values()) sum.normalize();
      for (let i = 0; i < pos.count; i++) {
        const sum = corners[i];
        // Retain a fraction of the face normal at eroded edges.
        const edge=.54;
        normal.setXYZ(i, lerp(sum.x,normal.getX(i),edge),lerp(sum.y,normal.getY(i),edge),lerp(sum.z,normal.getZ(i),edge));
      }
      normal.needsUpdate = true;
      return g;
    }

    function makeRockGeometry(seed, detail) {
      const g = new T.IcosahedronGeometry(1, Math.max(2, detail || 2));
      const pos = g.attributes.position;
      const tint = new Float32Array(pos.count * 3);
      for (let i = 0; i < pos.count; i++) {
        const raw = new T.Vector3(pos.getX(i), pos.getY(i), pos.getZ(i)).normalize();
        const shaped = rockShellPoint(raw.x, raw.y, raw.z, seed);
        pos.setXYZ(i, shaped.x, shaped.y, shaped.z);
        const dust = geologyNoise(raw.x + raw.y * 0.3, raw.z, 8.2, seed + 51) * 0.042;
        const bedCoord = raw.y * 0.91 + raw.x * 0.13 - raw.z * 0.09;
        const bedWarp = geologyNoise(raw.x, raw.z, 1.5, seed + 7) * 2.5;
        const bandPhase = bedCoord * 14.2 + bedWarp
          + geologyNoise(raw.x * 0.73 + raw.y * 0.19, raw.z * 0.79 - raw.y * 0.13, 3.6, seed + 89) * 1.25;
        const bands = Math.sin(bandPhase);
        const seamBreak = .20 + .80 * smoothRamp((geologyNoise(raw.x * 1.2 + raw.y * .17,
          raw.z * 1.1 - raw.y * .21, 2.6, seed + 97) + .18) / .82);
        const seams = Math.pow(Math.max(0, 0.5 + 0.5 * Math.cos(bandPhase)), 5.5) * seamBreak;
        const spall = Math.pow(Math.max(0, 1 - Math.abs(geologyNoise(raw.x * 1.3 + raw.y * .19,
          raw.z * 1.1 - raw.y * .16, 4.7, seed + 29))), 7);
        const mineral = geologyNoise(raw.x * 0.7 + raw.y * 0.23, raw.z * 0.8, 3.4, seed + 83);
        const ochre = geologyNoise(raw.x * .41 + raw.y * .16, raw.z * .46 - raw.y * .12, 2.1, seed + 103);
        const dustCap = Math.max(0, raw.y) * 0.065;
        const oxide = 0.92 + bands * 0.12 + dust * 0.04 + mineral * 0.064 + ochre * 0.052;
        // Exposed ledges carry a pale dust film. Bed faces keep iron-rich
        // bands, with broader broken seams that remain visible at play scale.
        const shade = .72 + .32*smoothRamp((raw.y+.23)/.76) + geologyNoise(raw.x, raw.z, 3.7, seed + 73)*.052;
        tint[i * 3] = oxide * shade * (1.06 + Math.max(0, mineral) * 0.065 + ochre * .06 + bands * .035 - seams * .16 - spall * .11);
        tint[i * 3 + 1] = oxide * shade * (.985 + dustCap + Math.max(0, ochre) * .045 - bands * .015 - seams * .12 - spall * .10);
        tint[i * 3 + 2] = oxide * shade * (.91 + dustCap * 1.5 - Math.max(0, mineral) * .06 + seams * .16 + Math.max(0, ochre) * .03 - spall * .08);
      }
      g.setAttribute('color', new T.BufferAttribute(tint, 3));
      softenRockNormals(g);
      geometries.add(g);
      return g;
    }

    function addBox(parent, mat, x, y, z, sx, sy, sz, rotationY) {
      const item = mesh(parent, boxGeo, mat, x, y, z);
      item.scale.set(sx, sy, sz);
      if (rotationY) item.rotation.y = rotationY;
      return item;
    }

    function addSphere(parent, mat, x, y, z, sx, sy, sz) {
      const item = mesh(parent, sphereGeo, mat, x, y, z);
      item.scale.set(sx, sy, sz);
      return item;
    }


    // Build the terrain from the measured heights and simulated relief.
    // Surface contacts sample the rendered triangles with meshHeight.
    if(split)yield;
    const terrainGeo = new T.BufferGeometry();
    const terrainSegments = 188;
    const terrainSize = 112;
    const coreHorizonRange=coreWorld
      ?Math.max(terrainSize*Math.SQRT1_2+34,Math.min(1350,Math.sqrt(Math.max(0,1.65*(2*radiusMetres+1.65)))*1.12)):310;
    const regolithSpan = 1.55;
    const terrainVertexCount = (terrainSegments + 1) * (terrainSegments + 1);
    const terrainPos = new Float32Array(terrainVertexCount * 3);
    const terrainCol = new Float32Array(terrainPos.length);
    const terrainUv = new Float32Array(terrainVertexCount * 2);
    const cBase = new T.Color(0x76675e);
    const cDust = new T.Color(0xa47e63);
    const cLight = new T.Color(0xc7b79d);
    const cFerric = new T.Color(0x895b45);
    const cCrater = new T.Color(0x57463d);
    const cinderBasaltColor = new T.Color(0x303538);
    const cinderShelfColor = new T.Color(0x746c5b);
    const cinderOchreColor = new T.Color(0x98703a);
    const terrainColor = new T.Color();
    const collarColour = new T.Color().setRGB(.32,.22,.16);
    // HiRISE PSP_001488_1750 RED orthophoto. The detector values are
    // measured brightness, not an albedo or a mineral classification.
    // Use their local variation as a bounded tint on the existing vertices.
    // Same zero-based origin, rotation and pixel spacing as galeHeight.
    let groundDN=remote?null:atob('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');
    function fieldTone(x,z,r){
      if(r>=96)return 1;
      const scale=Math.SQRT1_2/1.0117467945795;
      const u=96+(x-z)*scale, v=96+(x+z)*scale;
      const i=Math.floor(u),j=Math.floor(v),k=j*193+i;
      const a=u-i,b=v-j;
      const dn=lerp(lerp(groundDN.charCodeAt(k),groundDN.charCodeAt(k+1),a),
                    lerp(groundDN.charCodeAt(k+193),groundDN.charCodeAt(k+194),a),b);
      return 1+clamp((dn-55)*.0055,-.24,.36)*(1-smoothRamp((r-73)/23));
    }
    function mineralDrift(x,z){
      return 1+.21*geologyNoise(x,z,.068,725)+.13*geologyNoise(x,z,.184,621);
    }
    for (let iz = 0; iz <= terrainSegments; iz++) {
      if(split&&iz&&iz%48===0)yield;
      for (let ix = 0; ix <= terrainSegments; ix++) {
        const index = iz * (terrainSegments + 1) + ix;
        const x = (ix / terrainSegments - 0.5) * terrainSize;
        const z = (iz / terrainSegments - 0.5) * terrainSize;
        const y = heightAt(x, z);
        if(remote){
          const k=index*3;
          terrainPos[k]=x;terrainPos[k+1]=y;terrainPos[k+2]=z;
          terrainColor.setHex(geology.toneAt(x,z)).toArray(terrainCol,k);
          terrainUv[index*2]=ix/terrainSegments;terrainUv[index*2+1]=iz/terrainSegments;
          continue;
        }
        const broadMottle = geologyNoise(x, z, 0.19, 701) * .38 + geologyNoise(x, z, .47, 991) * .19;
        const fineMottle = geologyNoise(x, z, 1.15, 119) * .045;
        const layerWarp = geologyNoise(x, z, .12, 31) * 1.85
          + geologyNoise(x,z,.31,1191)*.24;
        const phase = x * .64 + z * .23 + layerWarp;
        const strata = Math.sin(phase);
        const ferric = geologyNoise(x, z, .31, 357);
        const strataDrift=geologyNoise(x,z,.032,611)*.72+geologyNoise(x,z,.067,331)*.28;
        const colorPhase=phase+strataDrift*.82;
        const colorBed=Math.pow(Math.max(0,.5+.5*Math.sin(colorPhase)),4)
          *smoothRamp((ferric+.36+strataDrift*.16)/.82);
        const breakMask = smoothRamp((ferric + .27 + broadMottle * .22) / .78);
        const brokenBed = Math.pow(Math.max(0, .5 + .5 * strata), 7) * breakMask;
        const windDust = .5 + .5 * Math.sin((x * .41 + z * .57) + geologyNoise(x, z, .09, 52) * 1.35);
        const radius = Math.hypot(x, z);
        const landingFade = smoothRamp((radius - 14) / 6);
        const edgeFade = smoothRamp((56 - Math.max(Math.abs(x),Math.abs(z))) / 7);
        const reliefMask = landingFade * edgeFade;
        const weathering = geologyNoise(x,z,.34,1283);
        const visualRelief = reliefMask * clamp(
          broadMottle*.09 + fineMottle*.09 + (brokenBed-.18*breakMask)*.055 + weathering*.018,
          -.075,.085);
        terrainPos[index * 3] = x;
        terrainPos[index * 3 + 1] = y + visualRelief;
        terrainPos[index * 3 + 2] = z;
        terrainColor.copy(cBase)
          .lerp(cDust, clamp(.51 + broadMottle, 0, 1))
          .lerp(cLight, .045 + Math.max(0, strata) * .065 + brokenBed * .105 + Math.max(0, windDust - .77) * .11)
          .lerp(cFerric, .02 + Math.max(0, ferric) * .04 + brokenBed * .04);
        terrainColor.lerp(cBase,colorBed*.17);
        terrainColor.lerp(cCrater,colorBed*(.10+Math.max(0,-strataDrift)*.07));
        terrainColor.lerp(cFerric,colorBed*(.055+Math.max(0,strataDrift)*.11));
        const craterD = Math.hypot(x - deposit.x, z - deposit.z);
        if (craterD < 4.4) terrainColor.lerp(cCrater, (1 - craterD / 4.4) * .42);
        // Blend by radius before the first square edge comes into
        // view. The same variation continues across the surrounding ring.
        const collar=smoothRamp((radius-30)/21);
        terrainColor.lerp(collarColour,collar);
        // Discontinuous exposures between dust sheets. These are a
        // simulated surface layer, independent of the orbital measurement.
        const drift=smoothRamp((windDust+.46*broadMottle-.30)*1.94);
        const pavement=smoothRamp(.26+ferric*.84+fineMottle*7.8);
        const cover=(1-collar)*(.16*drift-.36*pavement+.105*broadMottle);
        terrainColor.r*=1+cover;
        terrainColor.g*=1+.79*cover;
        terrainColor.b*=1+.53*cover;
        if (isCinder) {
          const local = cinderFieldAt(x, z);
          const basaltMottle = geologyNoise(x, z, .21, 3119);
          terrainColor.lerp(cinderBasaltColor, clamp(local.exposure * (.82 + basaltMottle * .055), 0, .90));
          terrainColor.lerp(cinderShelfColor, clamp((local.innerShelf * .31 + local.outerShelf * .23) * local.gate, 0, .34));
          const seamHalo = (1 - smoothRamp((craterD - 2.1) / 2.7)) * .19;
          terrainColor.lerp(cinderOchreColor, seamHalo);
        }
        const grain = (.985 + fineMottle)*lerp(1,mineralDrift(x,z),collar)*fieldTone(x,z,radius);
        terrainCol[index * 3] = terrainColor.r * grain;
        terrainCol[index * 3 + 1] = terrainColor.g * grain;
        terrainCol[index * 3 + 2] = terrainColor.b * grain;
        terrainUv[index * 2] = ix / terrainSegments;
        terrainUv[index * 2 + 1] = iz / terrainSegments;
      }
    }
    if(split)yield;
    const terrainIndices = new Uint16Array(terrainSegments * terrainSegments * 6);
    let terrainIndex = 0;
    for (let iz = 0; iz < terrainSegments; iz++) {
      for (let ix = 0; ix < terrainSegments; ix++) {
        const a = iz * (terrainSegments + 1) + ix;
        const b = a + 1;
        const c = a + terrainSegments + 1;
        const d = c + 1;
        terrainIndices[terrainIndex++] = a;
        terrainIndices[terrainIndex++] = c;
        terrainIndices[terrainIndex++] = b;
        terrainIndices[terrainIndex++] = b;
        terrainIndices[terrainIndex++] = c;
        terrainIndices[terrainIndex++] = d;
      }
    }
    // Wind-blown dust gathers in local hollows. Darker, exposed layers
    // follow contours instead of the texture grid. Use the actual slope
    // and two curvature scales on the near mesh. Preserve its outer edge.
    const stride=terrainSegments+1;
    const invStep=terrainSegments/terrainSize;
    for(let iz=4;iz<terrainSegments-3;iz++){
      if(split&&iz%65===0)yield;
      for(let ix=4;ix<terrainSegments-3;ix++){
        const i=(iz*stride+ix)*3, h=terrainPos[i+1], x=terrainPos[i], z=terrainPos[i+2];
        const r2=x*x+z*z;
        if(r2<90)continue;
        const extent=smoothRamp((r2-90)/190)*(1-smoothRamp((Math.max(Math.abs(x),Math.abs(z))-42)/11));
        const east=terrainPos[i+4],west=terrainPos[i-2];
        const north=terrainPos[i+1-3*stride],south=terrainPos[i+1+3*stride];
        const dx=.5*invStep*(east-west), dz=.5*invStep*(south-north);
        const slope=Math.min(1,(dx*dx+dz*dz)*4.8);
        const mid=terrainPos[i+13]+terrainPos[i-11]+terrainPos[i+1-12*stride]+terrainPos[i+1+12*stride]-4*h;
        const relief=(4*h-east-west-north-south)*1.4-.22*mid;
        const seam=Math.sin(h*3.5+.24*x-.11*z+.7*Math.sin(.34*z));
        const bed=clamp(.35+slope*.52+relief*.32+.34*seam,0,1);
        const amount=extent*(.12+.82*slope);
        const scarp=extent*slope;
        const joint=geologyNoise(x,z,.96,812);
        const ledge=smoothRamp(.42+seam*.62+joint*.4);
        const gain=1+extent*clamp(.43*relief+.17*seam*slope,-.41,.28)
          +scarp*(.26*joint-.43*ledge+.08);
        terrainCol[i]*=gain*(1-.51*amount*bed);
        terrainCol[i+1]*=gain*(1-.39*amount*bed);
        terrainCol[i+2]*=gain*(1-.22*amount*bed);
      }
    }
    terrainGeo.setAttribute('position', new T.BufferAttribute(terrainPos, 3));
    terrainGeo.setAttribute('color', new T.BufferAttribute(terrainCol, 3));
    terrainGeo.setAttribute('uv', new T.BufferAttribute(terrainUv, 2));
    terrainGeo.setIndex(new T.BufferAttribute(terrainIndices, 1));
    terrainGeo.computeVertexNormals();
    if(split)yield;
    const groundMap=makeRegolith(windTile());
    // Use the existing PolyCam preview as a contrast reference, not a
    // registered map. Keep the generated grain if the photo is offline.
    // Pack it into the regolith texture's existing alpha channel. It
    // carries surface contrast only. No new sampler or pass is needed.
    if(bennu){
      const reference=new Image();
      reference.onload=()=>{
        if(disposed)return;
        const canvas=document.createElement('canvas');
        canvas.width=canvas.height=256;
        const ctx=canvas.getContext('2d');
        if(!ctx)return;
        try{
          ctx.drawImage(reference,32,12,356,356,0,0,256,256);
          const input=ctx.getImageData(0,0,256,256).data, out=groundMap.image.data;
          for(let j=0;j<256;j++)for(let i=0;i<256;i++){
            const k=(j*256+i)*4;
            const edge=smoothRamp(Math.min(i,j,255-i,255-j)/15);
            out[k+3]=clamp(128+edge*(input[k]-84)*1.58+(out[k+3]-128)*.24,0,255);
          }
          groundMap.needsUpdate=true;
        }catch{
          // Restricted canvas access keeps the original procedural map.
        }finally{canvas.width=canvas.height=1;}
      };
      reference.src='bennu-boulders.jpg';
    }
    const ground=mesh(scene,terrainGeo,material(new T.MeshStandardMaterial({
      color:0xc4d1e3,map:groundMap,vertexColors:true,roughness:.94,metalness:0
    })));
    // The pad and both rock fields are static. Use renderer frustum
    // tests to skip the near ground when it is below the flight camera.
    ground.frustumCulled = true;

    // A low, continuous skirt adds broken bedding at the distant edge.
    const ridgeAngles = new Float32Array(336);
    // Simulated pressure ridges beyond the solid ice. Distances are
    // measured from the shared edge. Only evaluate the active bands.
    function iceRelief(x,z,d){
      const warp=2.7*geologyNoise(x,z,.021,3101)+.8*geologyNoise(x,z,.067,3103);
      const crossWarp=2.1*geologyNoise(x,z,.019,3107)+.6*geologyNoise(x,z,.058,3109);
      const along=.81*x+.59*z+warp,cross=-.59*x+.81*z+crossWarp;
      function band(k,w){const u=Math.sin(k*Math.PI)/w;return Math.exp(-u*u);}
      let y=0;
      if(d<24){
        const ridge=1.02*band(along/8.8,.29)+.48*band(cross/14.6,.22);
        const broken=ridge*(.76+.24*geologyNoise(x,z,.037,3113))
          -.57*band((cross+3.1)/11.7,.17)+.17*geologyNoise(x,z,.16,3119);
        y+=broken*smoothRamp(d/3.2)*(1-smoothRamp((d-17)/7));
      }
      if(d>15 && d<78){
        const shelf=.50*geologyNoise(x,z,.034,3127)+.22*geologyNoise(x,z,.11,3129)
          +.11*geologyNoise(x,z,.29,3131);
        y+=shelf*smoothRamp((d-15)/15)*(1-smoothRamp((d-62)/16));
      }
      if(d>60){
        const crest=along+1.7*geologyNoise(x,z,.043,3137);
        const cut=cross+1.3*geologyNoise(x,z,.051,3139);
        const high=3*geologyNoise(x,z,.024,3143)+geologyNoise(x,z,.074,3147)
          +.34*geologyNoise(x,z,.21,3151)+1.22*band(crest/13.8,.25)-.62*band((cut+4.4)/18.1,.17);
        y+=high*smoothRamp((d-60)/23);
      }
      return y;
    }
    let remoteTerrain;
    function* makeRemoteRange(){
      if(coreWorld){yield* makeCoreRange();return;}
      // Copy the 752 actual edge samples. A strip of triangles joins them
      // to 376 outward rays without overlapping surfaces or T junctions.
      const rays=376, bands=40, boundary=2*rays, count=boundary+bands*rays;
      const pos=new Float32Array(count*3), col=new Float32Array(count*3);
      const uv=new Float32Array(count*2), indices=new Uint16Array(rays*(9+6*(bands-1)));
      const last=terrainSegments,row=last+1;
      function border(i){
        const k=i%last;
        if(i<last)return k;
        if(i<2*last)return k*row+last;
        if(i<3*last)return last*row+last-k;
        return (last-k)*row;
      }
      for(let i=0;i<boundary;i++){
        const p=border(i);
        for(let j=0;j<3;j++){
          pos[3*i+j]=terrainPos[3*p+j];col[3*i+j]=terrainCol[3*p+j];
        }
        uv[2*i]=terrainUv[2*p];uv[2*i+1]=terrainUv[2*p+1];
      }
      ridgeAngles.fill(-Math.PI);
      let n=0;
      function face(a,b,c){indices[n++]=a;indices[n++]=b;indices[n++]=c;}
      for(let a=0;a<rays;a++){
        if(split&&a&&a%94===0)yield;
        const left=a*2, right=(left+2)%boundary, next=(a+1)%rays;
        const x0=pos[3*left],z0=pos[3*left+2],edge=Math.hypot(x0,z0);
        const dx=x0/edge,dz=z0/edge;
        const start=bennu?Math.atan2(edge,bennuHeightSample(x0,z0)):0;
        const az=Math.round((Math.atan2(z0,x0)/(2*Math.PI)+1)*ridgeAngles.length)%ridgeAngles.length;
        let top=-Math.PI/2;
        face(left,left+1,boundary+a);
        face(left+1,boundary+next,boundary+a);
        face(left+1,right,boundary+next);
        for(let j=1;j<=bands;j++){
          const base=boundary+(j-1)*rays,i=base+a;
          let r,y,arc;
          if(bennu){
            // Radial samples extend over the visible limb. Preserve the
            // measured ellipsoidal profile instead of drawing a sphere.
            const angle=start+.0125*j+(2.16-start-.0125*bands)*(j/bands)**2;
            const radius=210+bennuField.charCodeAt(57*57+i-boundary)/3;
            r=radius*Math.sin(angle);
            y=radius*Math.cos(angle)-bennuOrigin;
            arc=edge+(angle-start)*bennuOrigin;
          }else{
            arc=r=edge+2.48*j;
            y=heightAt(dx*r,dz*r)+iceRelief(dx*r,dz*r,r-edge);
          }
          const x=dx*arc,z=dz*arc;
          pos[3*i]=dx*r;pos[3*i+1]=y;pos[3*i+2]=dz*r;
          uv[2*i]=.5+x/terrainSize;uv[2*i+1]=.5+z/terrainSize;
          // Suppress high-frequency colour noise on long, sparse faces.
          // It would otherwise turn each ray into a bright or dark stripe.
          terrainColor.setHex(geology.toneAt(x,z));
          const fade=smoothRamp((arc-edge)/26);
          const bedTone=icy?.59:.047;
          const strength=fade*(bennu?.87:.62);
          col[3*i]=lerp(terrainColor.r,bedTone,strength);
          col[3*i+1]=lerp(terrainColor.g,bedTone*(icy?1.09:.98),strength);
          col[3*i+2]=lerp(terrainColor.b,bedTone*(icy?1.15:.95),strength);
          top=Math.max(top,Math.atan2(y-1.65,r));
          if(j<bands){
            face(i,base+next,i+rays);
            face(base+next,base+next+rays,i+rays);
          }
        }
        ridgeAngles[az]=Math.max(ridgeAngles[az],top);
      }
      // The square edge subtends uneven angles in the visor strip.
      for(let i=0;i<ridgeAngles.length;i++){
        if(ridgeAngles[i]<-2){
          const m=ridgeAngles.length;
          ridgeAngles[i]=.5*(ridgeAngles[(i+m-1)%m]+ridgeAngles[(i+1)%m]);
        }
      }
      const geo=geometry(new T.BufferGeometry());
      geo.setAttribute('position',new T.BufferAttribute(pos,3));
      geo.setAttribute('color',new T.BufferAttribute(col,3));
      geo.setAttribute('uv',new T.BufferAttribute(uv,2));
      geo.setIndex(new T.BufferAttribute(indices,1));
      geo.computeVertexNormals();
      const near=terrainGeo.attributes.normal,far=geo.attributes.normal;
      const normal=new T.Vector3(),outer=new T.Vector3();
      for(let i=0;i<boundary;i++){
        const k=border(i);
        normal.fromBufferAttribute(near,k).add(outer.fromBufferAttribute(far,i)).normalize();
        near.setXYZ(k,normal.x,normal.y,normal.z);
        far.setXYZ(i,normal.x,normal.y,normal.z);
      }
      // A small baked crevice term follows the measured slopes. The
      // unlit hemisphere receives only weak reflected light in vacuum.
      if(bennu){
        for(let i=boundary;i<count;i++){
          const k=i*3, radius=Math.hypot(pos[k],pos[k+1]+bennuOrigin,pos[k+2]);
          const sun=(pos[k]*solar.x+(pos[k+1]+bennuOrigin)*solar.y+pos[k+2]*solar.z)/radius;
          const night=.24+.76*smoothRamp((sun+.14)/.32);
          const left=i%rays?i-1:i+rays-1, right=(i+1)%rays?i+1:i-rays+1;
          const curvature=2*bennuField.charCodeAt(3249+i-boundary)
            -bennuField.charCodeAt(3249+left-boundary)-bennuField.charCodeAt(3249+right-boundary);
          const gain=night*(1+clamp(curvature*.022,-.23,.12));
          col[k]*=gain;col[k+1]*=gain;col[k+2]*=gain;
        }
      }
      remoteTerrain=mesh(scene,geo,ground.material);
    }
    function* makeCoreRange(){
      // Geometric radial spacing keeps the far triangles close to square.
      // A low-pass world-space detail level removes aliasing at that scale.
      const rays=376,bands=64,boundary=2*rays,count=boundary+bands*rays;
      const pos=new Float32Array(count*3),col=new Float32Array(count*3),normals=new Float32Array(count*3);
      const uv=new Float32Array(count*2),indices=new Uint16Array(rays*(9+6*(bands-1)));
      const last=terrainSegments,row=last+1;
      const horizonTone=new T.Color(coreVisual.fog);
      function border(i){
        const k=i%last;
        if(i<last)return k;
        if(i<2*last)return k*row+last;
        if(i<3*last)return last*row+last-k;
        return (last-k)*row;
      }
      for(let i=0;i<boundary;i++){
        const p=border(i);
        for(let j=0;j<3;j++){pos[3*i+j]=terrainPos[3*p+j];col[3*i+j]=terrainCol[3*p+j];}
        const sourceNormal=terrainGeo.attributes.normal;
        normals[3*i]=sourceNormal.getX(p);normals[3*i+1]=sourceNormal.getY(p);normals[3*i+2]=sourceNormal.getZ(p);
        uv[2*i]=terrainUv[2*p];uv[2*i+1]=terrainUv[2*p+1];
      }
      ridgeAngles.fill(-Math.PI);
      let n=0;
      function face(a,b,c){indices[n++]=a;indices[n++]=b;indices[n++]=c;}
      for(let a=0;a<rays;a++){
        if(split&&a&&a%94===0)yield;
        const left=a*2,right=(left+2)%boundary,next=(a+1)%rays;
        const x0=pos[3*left],z0=pos[3*left+2],edge=Math.hypot(x0,z0);
        const dx=x0/edge,dz=z0/edge;
        const end=Math.max(edge+30,coreHorizonRange);
        const logRange=Math.log(end/edge);
        const az=Math.round((Math.atan2(z0,x0)/(2*Math.PI)+1)*ridgeAngles.length)%ridgeAngles.length;
        let top=-Math.PI/2;
        face(left,left+1,boundary+a);
        face(left+1,boundary+next,boundary+a);
        face(left+1,right,boundary+next);
        for(let j=1;j<=bands;j++){
          const base=boundary+(j-1)*rays,i=base+a;
          const t=j/bands,arc=edge*Math.exp(logRange*t);
          const x=dx*arc,z=dz*arc;
          const radialSpacing=arc*logRange/bands;
          const angularSpacing=arc*Math.PI*2/rays;
          const footprint=Math.max(radialSpacing,angularSpacing);
          const targetDetail=clamp(2.15/footprint,.02,1);
          const detail=1+(targetDetail-1)*smoothRamp((arc-edge)/24);
          const y=heightAt(x,z,detail);
          pos[3*i]=x;pos[3*i+1]=y;pos[3*i+2]=z;
          uv[2*i]=.5+x/terrainSize;uv[2*i+1]=.5+z/terrainSize;
          terrainColor.setHex(geology.toneAt(x,z,detail));
          const haze=coreVisual.atmosphere>0
            ?smoothRamp((arc-edge)/Math.max(80,(end-edge)*.82))*(.34+.16*coreVisual.atmosphere)
            :smoothRamp((arc-edge)/Math.max(100,(end-edge)*.86))*.10;
          terrainColor.lerp(horizonTone,haze).toArray(col,3*i);
          // The radius-scaled surface normal stays smooth across every band.
          const vertical=radiusMetres+y;
          const invNormal=1/Math.max(1,Math.hypot(x,vertical,z));
          normals[3*i]=x*invNormal;normals[3*i+1]=vertical*invNormal;normals[3*i+2]=z*invNormal;
          top=Math.max(top,Math.atan2(y-1.65,arc));
          if(j<bands){
            face(i,base+next,i+rays);
            face(base+next,base+next+rays,i+rays);
          }
        }
        ridgeAngles[az]=Math.max(ridgeAngles[az],top);
      }
      for(let i=0;i<ridgeAngles.length;i++){
        if(ridgeAngles[i]<-2){
          const m=ridgeAngles.length;
          ridgeAngles[i]=.5*(ridgeAngles[(i+m-1)%m]+ridgeAngles[(i+1)%m]);
        }
      }
      const geo=geometry(new T.BufferGeometry());
      geo.setAttribute('position',new T.BufferAttribute(pos,3));
      geo.setAttribute('color',new T.BufferAttribute(col,3));
      geo.setAttribute('uv',new T.BufferAttribute(uv,2));
      geo.setAttribute('normal',new T.BufferAttribute(normals,3));
      geo.setIndex(new T.BufferAttribute(indices,1));
      const near=terrainGeo.attributes.normal,far=geo.attributes.normal;
      const normal=new T.Vector3(),outer=new T.Vector3();
      for(let i=0;i<boundary;i++){
        const k=border(i);
        normal.fromBufferAttribute(near,k).add(outer.fromBufferAttribute(far,i)).normalize();
        near.setXYZ(k,normal.x,normal.y,normal.z);
        far.setXYZ(i,normal.x,normal.y,normal.z);
      }
      remoteTerrain=mesh(scene,geo,ground.material);
    }
    function* makeDistantRange() {
      if(remote){yield* makeRemoteRange();return;}
      const sectors = 336, bands = 46, vertices = sectors * (bands + 1);
      const positions = new Float32Array(vertices * 3);
      const colors = new Float32Array(positions.length);
      const indices = [];
      const ochre = new T.Color(0xa47762), shale = new T.Color(0x5f4d46), pale = new T.Color(0xc29b7b), rock = new T.Color();
      const apronUv=new Float32Array(2*vertices);
      for (let a = 0; a < sectors; a++) {
        if(split&&a&&a%84===0)yield;
        const angle = a / sectors * Math.PI * 2;
        const ca = Math.cos(angle), sa = Math.sin(angle);
        for (let j = 0; j <= bands; j++) {
          const edge = 56 / Math.max(Math.abs(ca), Math.abs(sa));
          const radius = edge - 4.1 + j * 2.18, x = ca * radius, z = sa * radius;
          const mid = geologyNoise(x, z, .081, 253), high = geologyNoise(x, z, .26, 381);
          const formation=geologyNoise(x,z,.028,773), alteration=geologyNoise(x,z,.061,902);
          // Broad material variation interrupts repeated color bands without
          // changing the measured terrain heights or simulated relief shape.
          const basin=geologyNoise(x,z,.013,1903), dune=geologyNoise(x,z,.043,1741);
          const aeolian=geologyNoise(x,z,.115,533);
          // Outside the sampled strip, a clamped one-pixel profile can
          // form parallel ridges. Blend adjacent points across the rim.
          const beyond=Math.max(Math.abs(x+z)*Math.SQRT1_2-56,Math.abs(x-z)*Math.SQRT1_2-121);
          const w=smoothRamp(beyond/34)*smoothRamp(j/7)*(1-smoothRamp((j-30)/11));
          const dx=w*6,dz=w*3;
          const border=w?((galeHeight(x+dx,z-dz)+galeHeight(x-dx,z+dz)+
            galeHeight(x+dz,z+dx)+galeHeight(x-dz,z-dx))*.25-galeHeight(x,z)):0;
          // Broken scarps on the simulated apron. Keep the edges shared
          // with the near ground and the orbital mesh at their old heights.
          const tooth=smoothRamp(j/6)*(1-smoothRamp((j-31)/10));
          const cut=geologyNoise(x,z,.14,2351);
          const y=heightAt(x,z)-(j===0?1.45:0)+high*.19*smoothRamp(j/8)+w*(border+mid*1.23)
            +tooth*(.48*high+.86*Math.max(0,cut-.12));
          const i = j * sectors + a;
          ridgeAngles[a] = Math.max(ridgeAngles[a], Math.atan2(y - 1.65, radius));
          positions[i * 3] = x;
          positions[i * 3 + 1] = y;
          positions[i * 3 + 2] = z;
          const bedding = Math.sin(y * 1.82 + mid * 1.4 + high * .55 + formation * .7 + alteration * .22);
          const brokenSeam = Math.pow(Math.max(0, .5 + .5 * bedding), 5)
            * (.58 + .42 * Math.max(0, high))
            * (.52 + .48 * smoothRamp((cut + .32*formation + .18*mid + .18)*1.55));
          const weatheredBed = smoothRamp((.42*cut + .31*formation + .2*alteration + .12*high + .2)*1.35);
          rock.copy(ochre)
            .lerp(shale, clamp(.24 + .14 * Math.sin(y * 2.25 + mid + formation * .38) + .17 * high
              + brokenSeam * .17 + weatheredBed * .09 + Math.max(0,formation) * .035,0,.78))
            .lerp(pale, .018 + Math.max(0, bedding) * .045 + brokenSeam * .045 + Math.max(0,alteration) * .02);
          const weight=smoothRamp((radius-edge)/24)*(1-smoothRamp((radius-edge-59)/22));
          rock.multiplyScalar(.97).lerp(collarColour,1-weight*.93);
          // Break regular horizontal color bands with the same landform scales.
          const band=.5+.5*Math.sin(1.19*y+.17*x-.12*z+1.8*mid+.48*formation+.62*aeolian);
          rock.multiplyScalar(1+weight*clamp(.44*high+.27*mid-.19*band*band+.18*cut+.10*formation+.05*alteration,-.5,.35));
          rock.multiplyScalar(1+weight*(.10*basin+.06*dune+.025*aeolian));
          rock.multiplyScalar(lerp(mineralDrift(x,z),1,smoothRamp((radius-edge-67)/21)));
          apronUv[i*2]=.5+x/terrainSize;
          apronUv[i*2+1]=.5+z/terrainSize;
          rock.multiplyScalar(fieldTone(x,z,radius)).toArray(colors, i * 3);
          if (j < bands) {
            const next = j * sectors + (a + 1) % sectors;
            indices.push(i, next, i + sectors, next, next + sectors, i + sectors);
          }
        }
      }
      const geo = geometry(new T.BufferGeometry());
      geo.setAttribute('position', new T.BufferAttribute(positions, 3));
      geo.setAttribute('color', new T.BufferAttribute(colors, 3));
      geo.setIndex(indices);
      geo.computeVertexNormals();
      geo.setAttribute('uv',new T.BufferAttribute(apronUv,2));
      mesh(scene,geo,ground.material);
    }
    if(split)yield;
    yield* makeDistantRange();
    groundDN=null;
    // Weathered clasts share four softened forms and are batched by material.
    if(split)yield;
    const rockSeeds = [1401, 1402, 1403, 1404];
    const rockGeometries = rockSeeds.map((seed, i) => makeRockGeometry(seed, i < 2 ? 3 : 2));
    const rockWeatherCanvas = document.createElement('canvas');
    rockWeatherCanvas.width = rockWeatherCanvas.height = 256;
    const rockWeatherContext = rockWeatherCanvas.getContext('2d');
    // Broken beds, oxide mottling and fine wind abrasion share one small tile.
    const stonePixels = rockWeatherContext.createImageData(256, 256);
    const grit = seeded(342);
    const tau = Math.PI * 2;
    for (let y = 0; y < 256; y++) {
      // Keep the same random sequence across frames. On inbound flights
      // yield before the first strip and every 48 rows after that.
      if(split && y%48===0)yield;
      const v = y / 256;
      for (let x = 0; x < 256; x++) {
        const u = x / 256;
        const warp = 0.38 * Math.sin(tau * (u + 1.35 * v))
          + 0.23 * Math.sin(tau * (2.4 * u - 0.83 * v))
          + 0.13 * Math.cos(tau * (5.3 * u + 1.7 * v));
        const layer = 4.3 * v + 0.48 * u + warp + 0.16 * Math.sin(tau * (1.9 * v + 0.7 * u));
        const bed = Math.sin(tau * layer);
        const seamLine = 0.5 + 0.5 * Math.cos(tau * layer);
        const breakField = 0.5 + 0.5 * Math.sin(tau * (1.33 * u - 1.91 * v + 0.19 * warp))
          * Math.cos(tau * (0.71 * u + 2.37 * v));
        const seams = Math.pow(seamLine, 9) * (0.1 + 0.9 * breakField);
        const jointWave = Math.sin(tau * (3.13 * u + 1.72 * v) + 0.6 * Math.sin(tau * (1.1 * v - u)))
          * Math.cos(tau * (1.43 * u - 2.61 * v + 0.28 * warp));
        const joints = Math.pow(Math.max(0, 1 - Math.abs(jointWave)), 15);
        const mottle = 0.48 * Math.sin(tau * (1.7 * u + 1.4 * v))
          + 0.32 * Math.sin(tau * (4.1 * u - 2.8 * v)) + 0.20 * Math.cos(tau * (7.2 * u + 4.6 * v));
        const oxide = Math.sin(tau * (0.87 * u + 0.66 * v) + 0.43 * Math.sin(tau * (1.6 * v - u)));
        const value = 180 + 27 * mottle + 24 * bed + 5.2 * Math.sin(tau * (layer * 2 + 0.7 * u))
          + 2.2 * Math.sin(tau * (layer * 4.1 + v)) - 57 * seams - 35 * joints
          + 10 * (grit() - 0.5) + oxide * 3.2;
        const i = (y * 256 + x) * 4;
        stonePixels.data[i] = Math.max(0, Math.min(255, value + 11 + 14 * mottle + 4.5 * bed + 2 * joints + 3 * oxide));
        stonePixels.data[i + 1] = Math.max(0, Math.min(255, value + 0.5 * mottle - 1.5 * bed - joints));
        stonePixels.data[i + 2] = Math.max(0, Math.min(255, value - 12 - 12 * mottle + 4.5 * bed - 1.2 * joints - 3.5 * oxide));
        stonePixels.data[i + 3] = 255;
      }
    }
    if(split)yield;
    rockWeatherContext.putImageData(stonePixels, 0, 0);
    const rockWeatherRandom = seeded(80173);
    const rockWindAngle = Math.atan2(0.7, 1);
    for (let i = 0; i < 820; i++) {
      const x = rockWeatherRandom() * 256, y = rockWeatherRandom() * 256;
      const radius = 0.35 + rockWeatherRandom() * 1.65;
      rockWeatherContext.fillStyle = rockWeatherRandom() > 0.51 ? 'rgba(248,222,196,.11)' : 'rgba(49,38,34,.10)';
      rockWeatherContext.beginPath();
      rockWeatherContext.ellipse(x, y, radius * (1.3 + rockWeatherRandom() * 1.5), radius * (0.3 + rockWeatherRandom() * 0.5), rockWindAngle + (rockWeatherRandom() - 0.5) * 0.5, 0, Math.PI * 2);
      rockWeatherContext.fill();
    }
    // Short branching fissures interrupt the wind polish and the bed edges.
    for (let i = 0; i < 32; i++) {
      let x = rockWeatherRandom() * 256, y = rockWeatherRandom() * 256;
      let angle = rockWeatherRandom() * Math.PI * 2;
      const run = 5 + rockWeatherRandom() * 16;
      const points = [[x, y]];
      for (let step = 0; step < 4; step++) {
        angle += (rockWeatherRandom() - 0.5) * 0.8;
        x += Math.cos(angle) * run * 0.25;
        y += Math.sin(angle) * run * 0.25;
        points.push([x, y]);
      }
      const fractureWidth = 0.55 + rockWeatherRandom() * 0.70;
      const fractureShade = 0.13 + rockWeatherRandom() * 0.09;
      const fractureFill = 0.19 + rockWeatherRandom() * 0.13;
      for (let ox = -256; ox <= 256; ox += 256) {
        for (let oy = -256; oy <= 256; oy += 256) {
          rockWeatherContext.beginPath();
          rockWeatherContext.moveTo(points[0][0] + ox, points[0][1] + oy);
          for (let k = 1; k < points.length; k++) {
            rockWeatherContext.lineTo(points[k][0] + ox, points[k][1] + oy);
          }
          rockWeatherContext.strokeStyle = 'rgba(55,39,34,' + fractureShade + ')';
          rockWeatherContext.lineWidth = fractureWidth * 1.8;
          rockWeatherContext.stroke();
          // A muted gypsum-coloured fill sits inside the darker broken edge.
          rockWeatherContext.strokeStyle = 'rgba(204,181,157,' + fractureFill + ')';
          rockWeatherContext.lineWidth = fractureWidth * 0.72;
          rockWeatherContext.stroke();
        }
      }
    }
    rockWeatherContext.lineWidth = 0.58;
    for (let i = 0; i < 34; i++) {
      const x = rockWeatherRandom() * 256, y = rockWeatherRandom() * 256;
      const run = 7 + rockWeatherRandom() * 25;
      const dx = Math.cos(rockWindAngle), dy = Math.sin(rockWindAngle);
      const px = -dy, py = dx, bend = (rockWeatherRandom() - 0.5) * 2.2;
      rockWeatherContext.strokeStyle = 'rgba(58,43,37,' + (0.04 + rockWeatherRandom() * 0.06) + ')';
      for (let ox = -256; ox <= 256; ox += 256) {
        for (let oy = -256; oy <= 256; oy += 256) {
          const sx = x + ox, sy = y + oy;
          const ex = sx + dx * run, ey = sy + dy * run;
          if (Math.max(sx, ex) < 0 || Math.min(sx, ex) > 256 || Math.max(sy, ey) < 0 || Math.min(sy, ey) > 256) continue;
          rockWeatherContext.beginPath();
          rockWeatherContext.moveTo(sx, sy);
          rockWeatherContext.bezierCurveTo(sx + dx * run * 0.32 + px * bend, sy + dy * run * 0.32 + py * bend,
            sx + dx * run * 0.68 - px * bend * 0.45, sy + dy * run * 0.68 - py * bend * 0.45, ex, ey);
          rockWeatherContext.stroke();
        }
      }
    }
    const rockWeatherMap = texture(new T.CanvasTexture(rockWeatherCanvas));
    rockWeatherMap.wrapS = rockWeatherMap.wrapT = T.RepeatWrapping;
    rockWeatherMap.repeat.set(2, 2);
    if (T.SRGBColorSpace) rockWeatherMap.colorSpace = T.SRGBColorSpace;
    rockWeatherMap.needsUpdate = true;

    const rockMaterials = [palette.redRock, palette.darkRock, palette.basalt, palette.soil].map(function (source, index) {
      const result = material(source.clone());
      result.color.multiplyScalar([1.00, 1.02, 1.03, 1.02][index]); result.flatShading = false;
      result.vertexColors = true;
      result.roughness = [0.97, 0.98, 0.975, 0.98][index];
      result.map = rockWeatherMap;
      result.bumpMap = groundMap;
      result.needsUpdate = true;
      return result;
    });
    if(split)yield;
    // Sample the same Curiosity-derived grit as the ground. The broad
    // geological zones stay in the colour map. Read a fine dust layer and
    // differentiate it in screen space instead of fetching three taps
    // from a smooth weathering map. Whole UV periods meet at the seam.
    function stoneFinish(shader){
      shader.fragmentShader=shader.fragmentShader.replace('#include <map_fragment>',`
        #include <map_fragment>
        vec4 grains=texture2D(bumpMap,vMapUv*1.5);
        float dust=grains.r-.5;
        float layer=texture2D(map,vMapUv*vec2(1.,4.)).g-.5;
        float worn=1.36*dust+.62*layer;
        diffuseColor.rgb*=max(vec3(.32),vec3(1.+worn)+dust*vec3(-.09,.08,.19));
      `).replace('#include <roughnessmap_fragment>',`
        float roughnessFactor=clamp(roughness-.12*worn,.84,1.);
      `).replace('#include <normal_fragment_maps>',`
        float relief=dust+.76*layer;
        normal=perturbNormalArb(-vViewPosition,normal,vec2(dFdx(relief),dFdy(relief))*1.05,faceDirection);
      `);
    }
    // Only the bedrock and the three clasts use these materials. The
    // surrounding instanced rocks keep the unmodified stone shader.
    const scanOrigin = new T.Vector2(deposit.x, deposit.z);
    const scanPlane = new T.Vector4(1, 0, 0, 0);
    const quietScan = window.matchMedia?.('(prefers-reduced-motion: reduce)');
    function surveyFinish(shader) {
      stoneFinish(shader);
      shader.uniforms.surveyOrigin = { value: scanOrigin };
      shader.uniforms.surveyPlane = { value: scanPlane };
      shader.uniforms.coreStrike = { value: coreStrike };
      shader.vertexShader = `
        uniform vec2 surveyOrigin;
        varying vec3 surveyLocal;
      ` + shader.vertexShader.replace('#include <project_vertex>', `
        #include <project_vertex>
        surveyLocal = (modelMatrix * vec4(transformed, 1.)).xyz;
        surveyLocal.xz -= surveyOrigin;
      `);
      shader.fragmentShader = `
        uniform vec4 surveyPlane;
        uniform vec4 coreStrike;
        varying vec3 surveyLocal;
      ` + shader.fragmentShader.replace('#include <opaque_fragment>', `
        if (surveyPlane.w > 0.) {
          // A narrow leading edge crosses the real facets. Height contours
          // and progress lines stay fixed to the rock as the observer turns.
          float across = dot(surveyLocal.xz, surveyPlane.xy);
          float behind = surveyPlane.z - across;
          vec2 ticks = vec2(across * 4., surveyLocal.y * 7.);
          vec2 pixel = max(fwidth(ticks), vec2(.015));
          vec2 grid = 1. - smoothstep(vec2(0.), pixel, abs(fract(ticks+.5)-.5));
          grid *= 1. - smoothstep(vec2(.23), vec2(.54), pixel);
          float width = clamp(pixel.x * .36, .013, .06);
          float line = 1. - smoothstep(.002, width, abs(behind));
          float halo = 1. - smoothstep(0., .16, abs(behind));
          float trail = smoothstep(-.025,.015,behind) * (1. - .68*smoothstep(.05,1.48,behind));
          vec3 signal = vec3(.08,.91,.83) * (.23*halo + trail*(.11+.44*max(grid.y,.68*grid.x)));
          outgoingLight += surveyPlane.w * (signal + vec3(1.35,3.,2.7)*line);
        }
        if (coreStrike.w > 0.) {
          // The grain comes from the existing weather map. Three fracture
          // planes intersect the irregular face without a separate decal.
          vec3 q = surveyLocal - coreStrike.xyz;
          float r = length(q);
          float aa = clamp(fwidth(r), .001, .018);
          float front = .052 + .25 * coreStrike.w;
          if (r < front + .05) {
            float edge = r + .037 * worn;
            float load = smoothstep(0., .15, coreStrike.w);
            float mask = load * (1. - smoothstep(front*.58, front, edge));
            float width = .005 + .006 * coreStrike.w;
            vec3 splitAt = vec3(dot(q, vec3(.82,.38,-.42)),
                                dot(q, vec3(-.16,.91,.37)),
                                dot(q, vec3(.29,-.46,.84)));
            splitAt += .015 * vec3(worn, layer, dust);
            splitAt += .016 * (abs(fract(r * vec3(8.,11.,6.) + .25) - .5) - .25);
            vec3 seams = abs(splitAt) + r * vec3(.008,.031,.018);
            float seam = min(seams.x, min(seams.y, seams.z));
            float crack = 1. - smoothstep(width*.32, width+aa, seam);
            float lip = 1. - smoothstep(width, width*1.8+aa, seam);
            float bore = .033 + .03 * coreStrike.w;
            float pit = 1. - smoothstep(bore*.6, bore+aa, edge);
            float grit = 1. - smoothstep(bore, bore*1.92, edge);
            vec3 fresh = vec3(1.,1.21,1.48) * (1. + .46 * worn);
            vec3 crushed = (1. + fresh * (1.24*grit + .73*lip))
                         * (1. - .87*crack) * (1. - .94*pit);
            outgoingLight *= mix(vec3(1.), crushed, mask);
          }
        }
        #include <opaque_fragment>
      `);
    }
    for (const finish of rockMaterials) finish.onBeforeCompile = surveyFinish;
    // These fixed boulders share the weather map. Move the mineral tint
    // into the instance colour to draw each shape once. Keep the close
    // ore and bedrock materials independent.
    const rockBatches = [];
    const rockRecords = [];
    {
      const forms=rockGeometries.map(()=>[]);
      const weathered=material(rockMaterials[0].clone());
      weathered.color.setRGB(1,1,1);
      weathered.onBeforeCompile=stoneFinish;
      weathered.roughness=rockMaterials.reduce((v,m)=>v+m.roughness,0)/rockMaterials.length;
      const rockTransform = new T.Object3D();
      for (let i = 0; i < 50; i++) {
        const angle = random() * Math.PI * 2;
        const radius = 6 + random() * 20;
        const x = Math.cos(angle) * radius;
        const z = Math.sin(angle) * radius;
        if (Math.hypot(x - shipAt.x, z - shipAt.z) < 4.2) continue;
        if (Math.hypot(x - deposit.x, z - deposit.z) < 5.1) continue;
        const size = 0.22 + random() * 0.82;
        const geometryIndex = Math.floor(random() * rockGeometries.length);
        const materialIndex = Math.floor(random() * rockMaterials.length);
        const scaleX = size * (0.75 + random() * 0.7);
        const scaleY = size * (.28 + random() * .53);
        const scaleZ = size * (0.72 + random() * 0.6);
        // Root loose blocks in the triangles that actually receive their shadows.
        // A block on a bank settles below the uphill shoulder.
        const gradeX=meshHeight(x+.5,z)-meshHeight(x-.5,z);
        const gradeZ=meshHeight(x,z+.5)-meshHeight(x,z-.5);
        const sink=Math.min(.38*scaleY,.37*Math.hypot(gradeX*scaleX,gradeZ*scaleZ));
        rockTransform.position.set(x,meshHeight(x,z)+scaleY*.11-sink,z);
        rockTransform.scale.set(scaleX, scaleY, scaleZ);
        rockTransform.rotation.set(random() * .28, random() * Math.PI, random() * .23);
        rockTransform.updateMatrix();
        const mineral = geologyNoise(x, z, 0.43, 44 + geometryIndex);
        const brightness = 0.95 + mineral * 0.065;
        const tint = new T.Color().setRGB(brightness + mineral * 0.022, brightness + mineral * 0.004, brightness - mineral * 0.025);
        tint.multiply(rockMaterials[materialIndex].color);
        forms[geometryIndex].push({matrix:rockTransform.matrix.clone(),tint});
        // Measure each transformed weathered shell once. The scale alone
        // misses the square corners and tilt. Reserve room for the stance
        // and the toe while the unloaded foot changes direction.
        const data=rockGeometries[geometryIndex].attributes.position.array;
        const m=rockTransform.matrix.elements;
        let extent2=0;
        for(let k=0;k<data.length;k+=3){
          const a=data[k],b=data[k+1],c=data[k+2];
          const u=m[0]*a+m[4]*b+m[8]*c,v=m[2]*a+m[6]*b+m[10]*c;
          extent2=Math.max(extent2,u*u+v*v);
        }
        rockRecords.push({x,z,scaleX,scaleZ,top:scaleY*1.32,radius:Math.sqrt(extent2)+.34});
      }
      for(let i=0;i<forms.length;i++){
        const entries=forms[i];
        if(!entries.length)continue;
        const batch=new T.InstancedMesh(rockGeometries[i],weathered,entries.length);
        for(let k=0;k<entries.length;k++){
          batch.setMatrixAt(k,entries[k].matrix);
          batch.setColorAt(k,entries[k].tint);
        }
        batch.computeBoundingSphere();
        rockBatches.push(batch);
        scene.add(batch);
      }
    }

    const pebbleMat = material(new T.MeshStandardMaterial({ color: icy?0x9fbcca:remote?0x636367:0x947762, roughness: 0.99 }));
    if(split)yield;
    const pebbleGeo = geometry(new T.IcosahedronGeometry(0.15, 0));
    const pebblePos = pebbleGeo.attributes.position;
    const pebbleColors = new Float32Array(pebblePos.count*3);
    for (let i = 0; i < pebblePos.count; i++) {
      const v = new T.Vector3(pebblePos.getX(i), pebblePos.getY(i), pebblePos.getZ(i)).normalize();
      const shaped = rockShellPoint(v.x, v.y, v.z, 1873);
      // Chips split more easily along bedding. Recesses receive less
      // scattered daylight. Keep the shared chip origin at the centre.
      const lid=Math.min(.57,shaped.y+.09*shaped.x-.1*shaped.z);
      pebblePos.setXYZ(i, shaped.x * .15, lid * .15, shaped.z * .15);
      const albedo=.76+.34*smoothRamp(lid+.42);
      pebbleColors.set([albedo,albedo*.99,albedo*.96],i*3);
    }
    pebbleGeo.setAttribute('color',new T.BufferAttribute(pebbleColors,3));
    // Use the same fine-grain light response on nearby gravel.
    pebbleMat.map=rockWeatherMap;
    pebbleMat.bumpMap=groundMap;
    pebbleMat.onBeforeCompile=stoneFinish;
    pebbleMat.vertexColors=true;
    softenRockNormals(pebbleGeo);
    // Use the rendered triangle plane for deposits, scanner and loose stones.
    // These samples are all within the central 112 metre mesh.
    function meshHeight(x,z){
      const u=(x/terrainSize+.5)*terrainSegments, v=(z/terrainSize+.5)*terrainSegments;
      const ix=Math.floor(u),iz=Math.floor(v),a=u-ix,b=v-iz;
      const k=3*(iz*stride+ix)+1;
      return a+b<=1 ? (1-a-b)*terrainPos[k]+a*terrainPos[k+3]+b*terrainPos[k+3*stride]
        : (a+b-1)*terrainPos[k+3*stride+3]+(1-b)*terrainPos[k+3]+(1-a)*terrainPos[k+3*stride];
    }
    const pebbles = new T.InstancedMesh(pebbleGeo, pebbleMat, 1750);
    const dummy = new T.Object3D();
    let pebbleCount = 0;
    for (let i = 0; i < (icy?720:1750); i++) {
      const extent=i<750?60:18;
      const x = (random() - 0.5) * extent+3;
      const z = (random() - 0.5) * extent-3;
      if (Math.hypot(x - deposit.x, z - deposit.z) < 1.54 || Math.hypot(x - shipAt.x, z - shipAt.z) < 3.1) continue;
      const s = .08 + Math.pow(random(),3) * .61;
      const h=meshHeight(x,z);
      dummy.position.set(x, h + s * .016, z);
      dummy.rotation.set(random() * 1.4, random() * 6.2, random() * 1.4);
      const fracture=geologyNoise(x,z,2.1,1873);
      dummy.scale.set(s*(1.25+.31*fracture),s*(.69+.18*fracture),s*(.97-.16*fracture));
      dummy.updateMatrix();
      pebbles.setMatrixAt(pebbleCount++, dummy.matrix);
      if (pebbles.setColorAt) {
        const mineral = geologyNoise(x, z, 0.8, 73);
        const brightness = .98 + mineral * .16 + fracture*.12;
        const pebbleTint = new T.Color();
        pebbleTint.setRGB(brightness + mineral * 0.018, brightness + mineral * 0.005, brightness - mineral * 0.02);
        pebbles.setColorAt(pebbleCount - 1, pebbleTint);
      }
    }
    // Keep the landing area and seam scatter in their original seed order
    // until the contact map is baked. Then draw only the local tile window.
    const pebbleBaseCount=pebbleCount;
    pebbles.count=pebbleBaseCount;
    scene.add(pebbles);
    const chipSpan=8, chipSide=terrainSize/chipSpan, chipHalf=terrainSize*.5;
    const tileAt=v=>Math.min(chipSide-1,Math.max(0,Math.floor((v+chipHalf)/chipSpan)));
    const sourceTiles=new Map(), liveTiles=new Map();
    const tileReach=2, tileLimit=(tileReach*2+1)**2;
    const tileSeed=seedNumber(siteId);
    let cellX=-1,cellZ=-1,chipBuilds=0,chipEvictions=0;
    function chipBuffer(n){
      return {matrix:new Float32Array(n*16),color:new Float32Array(n*3),count:0};
    }
    function buildPebbleTile(i,j,key){
      chipBuilds++;
      const original=sourceTiles.get(key);
      const x0=i*chipSpan-chipHalf,z0=j*chipSpan-chipHalf;
      // The original 60 m scatter is centred on (3,-3). Extend only the
      // uncovered ground. Never advance the generator used by gameplay.
      if(x0>=-27&&x0+chipSpan<=33&&z0>=-33&&z0+chipSpan<=27)return original;
      const next=seeded(tileSeed ^ Math.imul(key+1,0x9e3779b1));
      const amount=icy?15:32, tile=chipBuffer((original?.count||0)+amount);
      if(original){
        tile.matrix.set(original.matrix);
        tile.color.set(original.color);
        tile.count=original.count;
      }
      for(let k=0;k<amount;k++){
        const x=x0+.18+next()*(chipSpan-.36),z=z0+.18+next()*(chipSpan-.36);
        if(Math.abs(x-3)<30&&Math.abs(z+3)<30)continue;
        const s=.13+.75*next()**2.6;
        const fracture=geologyNoise(x,z,2.1,1873);
        const mineral=geologyNoise(x,z,.8,73);
        const light=.95+mineral*.16+fracture*.12;
        // Embed the lower edge in the actual triangle, even on a bank.
        dummy.position.set(x,meshHeight(x,z)-s*.012,z);
        dummy.rotation.set(.5*(next()-.5),next()*Math.PI*2,.5*(next()-.5));
        dummy.scale.set(s*(1.25+.31*fracture),s*(.69+.18*fracture),s*(.97-.16*fracture));
        dummy.updateMatrix();
        dummy.matrix.toArray(tile.matrix,16*tile.count);
        const c=tile.count++*3;
        tile.color[c]=light+mineral*.018;tile.color[c+1]=light+mineral*.005;tile.color[c+2]=light-mineral*.02;
      }
      return tile;
    }
    function updatePebbles(x,z){
      const tx=tileAt(x),tz=tileAt(z);
      if(tx===cellX&&tz===cellZ)return;
      cellX=tx;cellZ=tz;
      for(const key of liveTiles.keys()){
        if(Math.abs(key%chipSide-tx)>tileReach||Math.abs(Math.floor(key/chipSide)-tz)>tileReach){
          liveTiles.delete(key);chipEvictions++;
        }
      }
      // Stable row order restores the same instance data on every visit.
      // At least 16 m separates the player from any changed row.
      let n=0;
      for(let j=Math.max(0,tz-tileReach);j<=Math.min(chipSide-1,tz+tileReach);j++){
        for(let i=Math.max(0,tx-tileReach);i<=Math.min(chipSide-1,tx+tileReach);i++){
          const key=j*chipSide+i;
          if(!liveTiles.has(key))liveTiles.set(key,buildPebbleTile(i,j,key));
          const tile=liveTiles.get(key);
          if(!tile||!tile.count)continue;
          const count=Math.min(tile.count,pebbles.instanceMatrix.count-n);
          if(count<=0)break;
          pebbles.instanceMatrix.array.set(tile.matrix.subarray(0,count*16),n*16);
          pebbles.instanceColor.array.set(tile.color.subarray(0,count*3),n*3);
          n+=count;
        }
      }
      pebbles.count=n;
      projectChipContacts((tx+.5)*chipSpan-chipHalf,(tz+.5)*chipSpan-chipHalf);
      for(const attribute of [pebbles.instanceMatrix,pebbles.instanceColor]){
        attribute.clearUpdateRanges();
        if(n)attribute.addUpdateRange(0,n*attribute.itemSize);
        attribute.needsUpdate=true;
      }
    }
    function finalisePebbles(){
      // Group the authored scatter once. Each tile stores just the used slots.
      const m=pebbles.instanceMatrix.array,c=pebbles.instanceColor.array;
      const ids=new Uint16Array(pebbleCount),sizes=new Uint16Array(chipSide*chipSide);
      for(let k=0;k<pebbleCount;k++){
        const id=tileAt(m[k*16+12])+chipSide*tileAt(m[k*16+14]);
        ids[k]=id;sizes[id]++;
      }
      for(let k=0;k<pebbleCount;k++){
        const id=ids[k];
        let tile=sourceTiles.get(id);
        if(!tile){tile=chipBuffer(sizes[id]);sourceTiles.set(id,tile);}
        const n=tile.count++;
        for(let v=0;v<16;v++)tile.matrix[n*16+v]=m[k*16+v];
        for(let v=0;v<3;v++)tile.color[n*3+v]=c[k*3+v];
      }
      // These chips never extend more than a metre above the terrain.
      if(!terrainGeo.boundingSphere)terrainGeo.computeBoundingSphere();
      pebbles.boundingSphere=terrainGeo.boundingSphere.clone();
      pebbles.boundingSphere.radius+=1;
      updatePebbles(player.x,player.z);
    }
    function pebbleStats(){
      return {count:pebbles.count,capacity:pebbles.instanceMatrix.count,tiles:liveTiles.size,
        limit:tileLimit,builds:chipBuilds,evictions:chipEvictions};
    }

    // Gale Crater, PSP_001488_1750 / PSP_001752_1750, NASA/JPL-Caltech/UArizona.
    // The flight uses the same origin and grid rotation as galeHeight. Heights
    // are in decimetres. The 700 nm detector band is not a true-colour image.
    // Preserve its local contrast under simulated dust and daylight.
    // Register the wider HiRISE RED image to the same local axes as the
    // height mesh. This distant projection uses the horizontal plane at
    // the origin. It is a radiance backdrop, never a collision surface.
    const distantGale = `
      // The central 512 source pixels of the HiRISE orthophoto use
      // 2 x 2 bins. Beyond them the footprint expands quadratically.
      // Invert x = 2t + max(0, t-128)^2 / 32 on each axis. The half
      // pixel offset aligns the detector centre with the height sample.
      vec2 redUV(vec2 localUV){
        vec2 p=(localUV-.5)*2048.+.5;
        vec2 d=max(abs(p)-256.,vec2(0.));
        vec2 cell=.5*min(abs(p),vec2(256.))+d/(1.+sqrt(1.+d/32.));
        return .5+sign(p)*cell/512.;
      }
      vec3 galeView(sampler2D atlas, vec3 ray, vec3 eye, float coverage) {
        float t=eye.y/max(-ray.y,.01);
        vec2 p=eye.xz+ray.xz*t;
        vec3 haze=mix(vec3(.835,.653,.526),vec3(.745,.578,.497),smoothstep(1400.,9500.,eye.y));
        // Fade in the HiRISE field from 5.65 km to 1.15 km. Use the
        // regional Viking and THEMIS band along the sightline above it.
        // The ray starts above the site. East and south follow the
        // HiRISE row/column rotation. Distances here are in kilometres.
        // The registered regional mosaic becomes legible soon after the
        // basin relief reaches the horizon. Keep a gradual blend at the
        // source edge without holding two atmospheric views for too long.
        float farMix=smoothstep(1.15,5.65,eye.y*.001);
        if(farMix>0.){
          float h=eye.y*.001;
          // Level out from the carrier's steeper view. Rotate only
          // the distant field. The ship stays on the same optical axis.
          float pitch=-.58*smoothstep(150.,1550.,h);
          vec3 axis=vec3(.838443,0.,-.544988);
          ray=ray*cos(pitch)+cross(axis,ray)*sin(pitch)+axis*dot(axis,ray)*(1.-cos(pitch));
          float radius=3396.19, r=radius+h;
          float b=-r*ray.y, c=h*(2.*radius+h);
          float disc=b*b-c;
          float span=c/max(.01,b+sqrt(max(0.,disc)));
          vec2 tangent=(eye.xz*.001+ray.xz*span)*.70710678;
          float east=tangent.x-tangent.y, south=tangent.x+tangent.y;
          float up=r+ray.y*span;
          // Equirectangular coordinates relative to the tile centre.
          // sin and cos of the site's planetocentric latitude.
          const float sl=-.083887, cl=.996475;
          float lat=asin(clamp((sl*up-cl*south)/radius,-1.,1.));
          float lon=atan(east,cl*up+sl*south);
          vec2 km=vec2(.16444,.22862)+radius*vec2(lon,-.0839849-lat);
          // Invert the same 4 km sinh scale used to pack the regional
          // band. The centre samples Gale at about 102 metres per texel.
          // Viking supplies the base. Local contrast comes from daytime
          // THEMIS infrared variations, not a measurement of colour.
          vec2 grid=km*.25;
          vec2 st=.5+(39.27337065/512.)*sign(grid)*log(abs(grid)+sqrt(1.+grid*grid));
          vec2 uvWide=clamp(st,vec2(.004),vec2(.996));
          float sampleDN=texture2D(atlas,vec2(uvWide.x,(2.+uvWide.y)/3.),-.45).r;
          float edge=1.-smoothstep(720.,1320.,max(abs(km.x),abs(km.y)));
          float mu=sqrt(max(0.,disc))/radius;
          float range=smoothstep(.0,.42,mu)*edge;
          float dust=smoothstep(8.,100.,h);
          vec3 field=mix(vec3(.745,.555,.443),vec3(.62,.424,.334),dust)
                    +vec3(.76,.625,.55)*(sampleDN-.37);
          vec3 limb=mix(haze,vec3(.669,.452,.367),dust);
          vec3 air=mix(limb,vec3(.033,.035,.059),smoothstep(.0,.036,ray.y+sqrt(c)/r)*dust);
          // Downward rays retain more measured surface radiance. Keep
          // atmospheric scatter strongest toward the limb.
          vec3 region=mix(air,field,range*(.72+.25*dust)*coverage);
          if(farMix>=1.)return region;
          haze=mix(haze,region,farMix);
        }
        vec2 uv=(vec2(1565.,3921.)+vec2(p.x-p.y,p.x+p.y)*.698897)/4608.;
        // A gradual oval falloff hides the map corners in a wide view.
        // Optical depth increases along a grazing ray.
        vec2 footprint=2.*uv-1.;
        float cover=(1.-smoothstep(.15,1.,dot(footprint,footprint)))*smoothstep(.05,.32,-ray.y);
        float shade=texture2D(atlas,vec2(uv.x,(1.+clamp(uv.y,.002,.998))/3.)).r;
        // The registered fine RED tile sharpens the nearby projection as
        // the camera comes down. Use the basin mesh's metre-to-UV mapping.
        // Distant views keep the single wide-band read.
        float localRadius=length(p);
        float nearBlend=(1.-smoothstep(655.,1100.,eye.y))
                       *(1.-smoothstep(690.,995.,localRadius));
        if(coverage>.01&&eye.y<1100.&&nearBlend>.001){
          vec2 nearUV=redUV(.5+vec2(p.x-p.y,p.x+p.y)*(.70710678/2072.0574));
          float nearRED=texture2D(atlas,vec2(nearUV.x,nearUV.y/3.)).r;
          shade=mix(shade,nearRED,nearBlend);
        }
        // A reconstructed palette preserves the single-band contrast.
        vec3 regolith=vec3(.608,.403,.292)+vec3(.69,.556,.449)*(shade-.37);
        float transmission=exp(-.00007*t);
        return mix(haze,regolith,cover*transmission*coverage);
      }
    `;
    function makeBasin(data){
      const height=new DataView(data,0,33282), step=16*1.0117467945795;
      function relief(u,v){
        const x=64+u/step,y=64+v/step;
        const i=Math.floor(x),j=Math.floor(y),k=2*(j*129+i);
        const a=x-i,b=y-j;
        return .1*((height.getInt16(k,true)*(1-a)+height.getInt16(k+2,true)*a)*(1-b)
          +(height.getInt16(k+258,true)*(1-a)+height.getInt16(k+260,true)*a)*b);
      }
      // The first band laps underneath the outer ring of the walkable
      // landscape. No measured vertex or collision surface is displaced.
      const sectors=224,bands=68,count=sectors*(bands+1);
      const xyz=new Float32Array(count*3),uv=new Float32Array(count*2);
      const index=new Uint16Array(sectors*bands*6);
      for(let a=0;a<sectors;a++){
        const az=a*2*Math.PI/sectors,c=Math.cos(az),s=Math.sin(az);
        const edge=56/Math.max(Math.abs(c),Math.abs(s))-4.1+46*2.18;
        for(let j=0;j<=bands;j++){
          const t=j/bands,r=edge-13+(1026-edge+13)*(.35*t+.65*t*t);
          const x=r*c,z=r*s,u=(x-z)*Math.SQRT1_2,v=(x+z)*Math.SQRT1_2;
          const k=j*sectors+a;
          let y=relief(u,v);
          if(j<13){
            const h=heightAt(x,z)+geologyNoise(x,z,.26,381)*.19;
            y=lerp(h,y,smoothRamp((r-edge)/44))-2.8*smoothRamp((edge-r)/10);
          }
          xyz[3*k]=x; xyz[3*k+1]=y; xyz[3*k+2]=z;
          uv[2*k]=.5+u/(128*step);uv[2*k+1]=.5+v/(128*step);
          if(j<bands){
            const n=j*sectors+(a+1)%sectors,p=k*6;
            index[p]=k;index[p+1]=n;index[p+2]=k+sectors;
            index[p+3]=n;index[p+4]=n+sectors;index[p+5]=k+sectors;
          }
        }
      }
      const geo=new T.BufferGeometry();
      geo.setAttribute('position',new T.BufferAttribute(xyz,3));
      geo.setAttribute('uv',new T.BufferAttribute(uv,2));
      geo.setIndex(new T.BufferAttribute(index,1));
      geo.computeVertexNormals();
      const red=new T.DataTexture(new Uint8Array(data,33282),512,1536,T.RedFormat);
      red.minFilter=T.LinearMipmapLinearFilter;red.magFilter=T.LinearFilter;
      red.generateMipmaps=true;red.needsUpdate=true;
      // Use the same linear-light material and tone mapping as the
      // landing pad. Match the outer collar before applying the RED band.
      const shader=new T.MeshStandardMaterial({map:red,roughness:.98});
      shader.onBeforeCompile=program=>{
        program.uniforms.terrainGrainMap={value:groundMap};
        program.uniforms.terrainJoin={value:terrainJoin};
        // Both meshes sample the same patch at the same world position.
        // The UV is affine. Evaluate it on vertices, not every fragment.
        program.vertexShader='varying vec2 vGrainUv;\n'+program.vertexShader.replace('#include <begin_vertex>',`
          #include <begin_vertex>
          vGrainUv=mat2(.8,-.6,.6,.8)*(position.xz+vec2(56.))*(.148/${regolithSpan});
        `);
        program.fragmentShader=distantGale+program.fragmentShader
          .replace('#include <common>','#include <common>\nuniform sampler2D terrainGrainMap; uniform vec3 terrainJoin; varying vec2 vGrainUv;')
          .replace('#include <map_fragment>',`
          float radius=length(vMapUv-vec2(.5))*2072.0574;
          float dn=texture2D(map,redUV(vMapUv)*vec2(1.,1./3.)).r*255.;
          float galeBand=.0679335572+dn*.0004053979;
          // Give the measured 700 nm radiance a little more visible local contrast.
          float relief=clamp((galeBand-.110)*19.,-.52,.82);
          diffuseColor.rgb*=vec3(.263,.138,.083)*(1.+relief*smoothstep(175.,270.,radius));
          float joinDetailWeight=terrainJoin.z*(1.-smoothstep(230.,520.,radius));
          // Compute gradients outside the radius branch for stable mip levels.
          vec2 dx=dFdx(vGrainUv),dy=dFdy(vGrainUv);
          if(joinDetailWeight>.001){
            vec4 grain=textureGrad(terrainGrainMap,vGrainUv,dx,dy);
            diffuseColor.rgb*=1.+dot(grain.ra-.5,vec2(.24,.28))*joinDetailWeight;
          }
        `).replace('#include <fog_fragment>',`
          #include <fog_fragment>
          float high=smoothstep(45.,340.,cameraPosition.y);
          vec3 vista=fogColor;
          // Keep the flat projection through the 880 m handoff, then let
          // the measured relief and finer image take over during the lower approach.
          float rim=max(smoothstep(690.,995.,radius),smoothstep(655.,865.,cameraPosition.y));
          if(high>0.&&rim>0.)vista=mix(vista,galeView(map,inverseTransformDirection(-vViewPosition,viewMatrix),cameraPosition,1.),high);
          gl_FragColor.rgb=mix(gl_FragColor.rgb,vista,rim);
        `);
      };
      skyMat.uniforms.farBand.value=red;
      const ring=new T.Mesh(geo,shader);
      ring.visible=false;
      scene.add(ring);
      return ring;
    }
    function requestBasin(){
      if(remote)return;
      if(approachRequest||basin||typeof fetch!=='function')return;
      const request=approachRequest=new AbortController();
      fetch('gale-approach.bin',{signal:request.signal,cache:'no-cache'})
        .then(response=>response.ok?response.arrayBuffer():null)
        .then(data=>{
          if(request!==approachRequest||disposed||!data||data.byteLength!==819714)return;
          // A late tile must never pop into an active descent.
          if(phase==='descent'&&phaseTime<entry-.55||phase==='ascent'&&lift<24||
             phase==='abort'&&lift<24){basin=makeBasin(data);mappedFor=0;basinPreparation=0;}
        }).catch(()=>{}); // The bundled local terrain remains available offline.
    }
    function releaseBasin(){
      approachRequest?.abort();approachRequest=null;
      basinPreparation=0;
      if(!basin)return;
      scene.remove(basin);
      basin.geometry.dispose();
      skyMat.uniforms.farBand.value=null;
      basin.material.map.dispose();
      basin.material.dispose();
      basin=null;
    }
    // Prepare the returning tile during boarding. Each frame does one step.
    function prepareAscentBasin(){
      if(!basin||basin.visible||basinPreparation===3||renderer.getContext().isContextLost())return;
      if(basinPreparation===0){
        const mapping=renderer.toneMapping;
        try{
          renderer.toneMapping=T.ACESFilmicToneMapping;
          renderer.compile(basin,camera,scene);
        }finally{renderer.toneMapping=mapping}
        basinPreparation=1;
      }else if(basinPreparation===1){
        renderer.initTexture(basin.material.map);
        basinPreparation=2;
      }else{
        if(renderer.extensions.has('KHR_parallel_shader_compile')){
          const program=renderer.properties.get(basin.material).currentProgram;
          if(!program?.program||!program.isReady())return;
          program.getUniforms();
        }
        basinPreparation=3;
      }
    }
    // Match the foreground to the basin while airborne. With no tile,
    // feather the same outer band into the dust behind it.
    const terrainJoin=new T.Vector3();
    function setHaze(){
      if(coreWorld){
        skyMat.blending=T.NormalBlending;
        skyMat.uniforms.skyOpacity.value=1;
        skyMat.uniforms.eyeRise.value=0;
        const clip=lift>90?1500:Math.max(310,Math.min(1500,coreHorizonRange+60));
        if(camera.far!==clip){
          camera.far=clip;camera.updateProjectionMatrix();
          skyDome.scale.setScalar(Math.max(1,clip/274));
        }
        if(coreVisual.atmosphere>0){
          scene.fog.near=Math.min(180,48+lift*.42);
          scene.fog.far=Math.max(scene.fog.near+90,Math.min(1200,groundVisibility+lift*1.25));
        }else{
          scene.fog.near=Math.min(Math.max(125,coreHorizonRange*.48),clip-45);
          scene.fog.far=clip;
        }
        return;
      }
      if(remote){
        skyMat.blending=T.NormalBlending;
        skyMat.uniforms.skyOpacity.value=1;
        skyMat.uniforms.eyeRise.value=0;
        const far=lift>90?1500:310;
        if(camera.far!==far){camera.far=far;camera.updateProjectionMatrix();skyDome.scale.setScalar(far===310?1:5);}
        scene.fog.near=145+lift;scene.fog.far=245+lift;
        return;
      }
      const aerial=basin&&lift>24;
      const blend=aerial?smoothRamp((lift-24)/10):0;
      // Resolve the grain only on the lower approach. Compute this once
      // per frame. At touchdown the walkable ground is unmodified.
      const grain=blend*smoothRamp((lift-29)/61)*(1-smoothRamp((lift-300)/300));
      terrainJoin.set(blend,smoothRamp(lift/24)*(1-blend),grain);
      skyMat.blending=T.NormalBlending;
      skyMat.uniforms.skyOpacity.value=1;
      skyMat.uniforms.eyeRise.value=0;
      skyMat.uniforms.mapWeight.value=1;
      if(basin)basin.visible=!!aerial;
      const haze=smoothRamp((lift-24)/105);
      const far=aerial?lerp(161,Math.hypot(1450,lift+15),haze)
        :lerp(groundVisibility,161,smoothRamp(lift/24));
      scene.fog.near=aerial?lerp(21,78,haze):21;
      scene.fog.far=far;
      const clip=aerial?2200:310;
      if(camera.far!==clip){
        camera.far=clip;camera.updateProjectionMatrix();
        skyDome.scale.setScalar(aerial?7:1);
      }
    }

    if(split)yield;
    const skyGeo = geometry(new T.SphereGeometry(274, 32, 18));
    const skyMat = material(new T.ShaderMaterial({
      side: T.BackSide, depthWrite: false, fog: false,
      uniforms: {solar:{value:solar},siteSky:{value:null},farBand:{value:null},galeMix:{value:0},skyOpacity:{value:1},eyeRise:{value:0},mapWeight:{value:1}},
      vertexShader: `
        varying vec3 vSky;
        varying vec2 vCloud;
        void main(){
          vSky=normalize(position);
          // SphereGeometry has split vertices on the longitude seam.
          // Use its continuous UVs to avoid a mip jump at the wrap.
          vCloud=vec2(2.*(1.-uv.x)+.54,4.32*(uv.y-.5));
          gl_Position=projectionMatrix*modelViewMatrix*vec4(position,1.);
        }`,
      fragmentShader: `
        ${distantGale}
        varying vec3 vSky;
        varying vec2 vCloud;
        uniform vec3 solar;
        uniform sampler2D farBand,siteSky;
        uniform float galeMix,skyOpacity,eyeRise,mapWeight;
        void main(){
          vec3 d=normalize(vSky);
          float h=cameraPosition.y+eyeRise;
          // Hold the orbital view through separation. Uncover the local
          // sky only on upward rays at the low end of the approach.
          float reach=galeMix*(1.-smoothstep(0.,.18,d.y)*(1.-smoothstep(1300.,6200.,h)));
          float theta=length(d-solar);
          float edge=max(.00025,fwidth(theta)*.55);
          vec3 sky=vec3(0.);
          if(reach<1.){
            float altitude=max(0.,d.y);
            float cover=textureLod(siteSky,vCloud+vec2(0.,.12*d.x-.04*d.z),0.).a;
            float ice=(cover-.265)*smoothstep(.025,.18,altitude)
                    *(1.-smoothstep(.44,.58,altitude))*(.82+.18*d.x);
            float path=exp(-altitude*4.35);
            float aureole=exp(-theta*3.45);
            sky=mix(vec3(.276,.270,.294),vec3(.835,.653,.526),path);
            sky+=vec3(.086,.032,.012)*(1.-path)*path*3.2;
            sky+=vec3(.225,.276,.307)*ice;
            sky+=vec3(.195,.145,.112)*aureole+vec3(.29,.245,.205)*exp(-theta*19.);
            sky=mix(sky,vec3(1.,.997,.985),1.-smoothstep(.0031-edge,.0031+edge,theta));
          }
          if(reach>0.)sky=mix(sky,galeView(farBand,d,cameraPosition+vec3(0.,eyeRise,0.),mapWeight),reach);
          gl_FragColor=vec4(sky,skyOpacity);
        }`
    }));
    const distantSurface=icy?'#define EUROPA\n'+
      `// Project the far surface on a sphere. Both the rim and the sky use the
// same ray and grain tile, so the last visible triangle has no hard edge.
uniform sampler2D siteDetail;
#ifdef EUROPA
uniform sampler2D galileo;
uniform float photoReady;
#endif
vec3 distantSite(vec3 d, float h, vec3 sunlight, vec3 space){
 float r=RADIUS_M;
 float horizon=-sqrt(h*(h+2.*r))/(r+h);
 float width=max(.0003,fwidth(d.y));
 if(d.y>=horizon+width)return space;
 float b=-(r+h)*d.y;
 float range=(h*(h+2.*r))/max(.01,b+sqrt(max(0.,b*b-h*(h+2.*r))));
 vec3 p=vec3(cameraPosition.x,h,cameraPosition.z)+range*d;
 vec3 n=normalize(p+vec3(0.,r,0.));
 vec2 uv=p.xz;
 float light=.29+.85*max(0.,dot(n,sunlight));
 vec2 coarse=textureLod(siteDetail,uv*.00013,0.).ra-.5;
 vec2 fine=textureLod(siteDetail,uv*.0016,clamp(log2(max(1.,range*.00085)),0.,7.)).ra-.5;
 #ifdef EUROPA
   // Galileo PIA18413 supplies the colours of the distant ice.
   // The projection and scale are artistic, not registered coordinates.
   vec2 centre=vec2(.61,.82);
   vec2 delta=mat2(.93,.368,-.368,.93)*uv;
   float radius=length(delta);
   vec2 loc=centre+delta/(3100.+radius*6.);
   vec3 ice=textureLod(galileo,loc,clamp(log2(max(1.,range*.00031)),0.,7.)).rgb;
   vec3 tint=mix(vec3(.73,.79,.85),ice*vec3(.91,.97,1.03)+vec3(.053,.092,.118),.85*photoReady);
 #endif
 float detail=.96+.21*coarse.r+.11*coarse.g+.29*fine.g;
 return mix(space,tint*light*detail,1.-smoothstep(horizon-width,horizon+width,d.y));
}
`.replace('RADIUS_M','1560800.'):'';
    if(remote){
      skyMat.uniforms.siteDetail={value:groundMap};
      if(icy){
        const ready=skyMat.uniforms.photoReady={value:0};
        const photo=texture(new T.TextureLoader().load('europa-pia18413.jpg',
          ()=>{if(!disposed)ready.value=1;},undefined,()=>{}));
        skyMat.uniforms.galileo={value:photo};
      }
      skyMat.fragmentShader=distantSurface+`// Local daylight model. The lower hemisphere continues behind the fixed
// mesh during transfer. It is illustrative, not a mapped landing location.
varying vec3 vSky;
uniform vec3 solar;
uniform float skyOpacity,eyeRise;
void main(){
 vec3 d=normalize(vSky);
 float h=max(0.,cameraPosition.y+eyeRise);
 float sun=length(d-solar);
 float aa=max(.0002,.7*fwidth(sun));
 vec3 sky=vec3(.005,.009,.018)+vec3(.22,.205,.18)*exp(-sun*55.);
 sky+=vec3(1.,.985,.96)*(1.-smoothstep(SUN_RAD-aa,SUN_RAD+aa,sun));
 #ifdef EUROPA
 sky=jovianDisc(sky,d);
 if(inspectJupiter){gl_FragColor=vec4(sky,1.);return;}
 #endif
 #ifdef EUROPA
 gl_FragColor=vec4(distantSite(d,h,solar,sky),skyOpacity);
 #else
 gl_FragColor=vec4(sky,skyOpacity);
 #endif
}
`.replaceAll('SUN_RAD',icy?'.0009':'.0046');
    }
    if(coreWorld){
      skyMat.uniforms.coreZenith={value:new T.Color(coreVisual.skyTop)};
      skyMat.uniforms.coreHorizon={value:new T.Color(coreVisual.skyHorizon)};
      skyMat.uniforms.coreRadius={value:radiusMetres};
      skyMat.uniforms.coreAtmosphere={value:coreVisual.atmosphere};
      skyMat.fragmentShader=`
varying vec3 vSky;
uniform vec3 solar,coreZenith,coreHorizon;
uniform float skyOpacity,eyeRise,coreRadius,coreAtmosphere;
void main(){
  vec3 d=normalize(vSky);
  float r=max(1.,coreRadius);
  float h=max(0.,cameraPosition.y+eyeRise);
  float horizon=-sqrt(max(0.,h*(h+2.*r)))/max(1.,r+h);
  float elevation=clamp((d.y-horizon)/max(.015,.72-horizon),0.,1.);
  float blend=elevation*elevation*(3.-2.*elevation);
  vec3 sky;
  if(coreAtmosphere<.05){
    float rim=exp(-abs(d.y-horizon)*32.);
    sky=coreZenith+coreHorizon*rim*.72;
  }else{
    float haze=exp(-max(0.,d.y-horizon)*(4.8/max(.25,coreAtmosphere)));
    sky=mix(coreHorizon,coreZenith,blend);
    sky=mix(sky,coreHorizon,clamp(haze*.17,0.,.34));
  }
  float sunDistance=length(d-solar);
  float aa=max(.0002,.7*fwidth(sunDistance));
  sky+=coreHorizon*exp(-sunDistance*22.)*.18;
  sky+=vec3(1.,.985,.96)*(1.-smoothstep(${joveSite?'.0009':'.0046'}-aa,${joveSite?'.0009':'.0046'}+aa,sunDistance));
  ${joveSite?'sky=jovianDisc(sky,d);':''}
  gl_FragColor=vec4(sky,skyOpacity);
}`;
    }
    if(joveSite){
      const [distance,bearing,altitude,longitude]=joveSite;
      // JPL PCK 00011 reference spheroid. Keep the catalogue's mean radius
      // for all other uses. The shader solves for the visible near surface.
      const equator=71492, polar=66854;
      const angle=Math.asin(equator/distance);
      const axis=new T.Vector3(Math.sin(bearing)*Math.cos(altitude),
        Math.sin(altitude),-Math.cos(bearing)*Math.cos(altitude));
      const east=new T.Vector3(Math.cos(bearing),0,Math.sin(bearing));
      const north=new T.Vector3().crossVectors(east,axis);
      const lamp=new T.Vector3(solar.dot(east),solar.dot(north),-solar.dot(axis));
      const ready={value:0},inspect={value:false};
      const map=texture(new T.TextureLoader().load('jupiter-opal.jpg',()=>{
        if(disposed)return;
        ready.value=1;
        if(optics)optics.dirty=true;
      },undefined,()=>{
        if(disposed)return;
        ready.value=-1;
        if(optics)optics.dirty=true;
      }));
      // This shader emits display RGB. The source JPEG is in display space.
      map.wrapS=T.RepeatWrapping;
      Object.assign(skyMat.uniforms,{
        jovianMap:{value:map},jovianReady:ready,inspectJupiter:inspect,
        jovianBasis:{value:new T.Matrix3().set(east.x,east.y,east.z,
          north.x,north.y,north.z,axis.x,axis.y,axis.z)},
        jovianLight:{value:lamp},
        jovianSize:{value:new T.Vector4(distance/equator,polar/equator,
          1/Math.tan(angle),longitude)}
      });
      optics={angle,distance,axis,ready,inspect,dirty:false,open:false};
      skyMat.fragmentShader=`
uniform sampler2D jovianMap;
uniform mat3 jovianBasis;
uniform vec4 jovianSize;
uniform vec3 jovianLight;
uniform float jovianReady;
uniform bool inspectJupiter;
vec3 jovianDisc(vec3 background, vec3 ray){
  vec3 dir=jovianBasis*ray;
  vec2 q=dir.xy/max(.5,dir.z);
  float ratio=jovianSize.y;
  vec2 p=q*vec2(1.,1./ratio);
  float a=dot(p,p);
  float rr=a*jovianSize.z*jovianSize.z;
  float edge=max(.00001,.54*fwidth(rr));
  float pixel=max(length(dFdx(q)),length(dFdy(q)));
  if(dir.z<.5 || rr>=1.+edge)return background;
  float z=sqrt(max(0.,1.-rr));
  float t=(jovianSize.x-z)/(1.+a);
  vec3 point=vec3(q*t,jovianSize.x-t);
  vec3 n=normalize(point*vec3(1.,1./(ratio*ratio),1.));
  float incidence=dot(n,jovianLight);
  float mu=max(0.,dot(n,vec3(-dir.xy,dir.z)));
  // North is up. The OPAL map ends near +/-80 degrees. Filter into
  // the last measured latitudes without sampling the black polar margins.
  float lon=atan(point.x,point.z)*.15915494;
  float lat=asin(clamp(n.y,-1.,1.))*.31830989;
  vec2 uv=vec2(jovianSize.w+lon,.5+clamp(lat,-.423,.423));
  float lod=clamp(log2(max(1.,pixel*t*161./max(.18,mu))),0.,3.);
  vec3 cloud;
  if(jovianReady>0.){
    cloud=textureLod(jovianMap,uv,lod).rgb;
  }else{
    float band=.5+.26*cos(48.*lat)+.16*sin(87.*lat)+.07*sin(173.*lat);
    cloud=mix(vec3(.52,.36,.27),vec3(.94,.86,.76),band);
  }
  float day=smoothstep(-.023,.055,incidence);
  float diffuse=sqrt(max(0.,incidence))*(.83+.17*mu);
  float limb=pow(1.-mu,3.);
  vec3 colour=cloud*(.065+day*(.17+1.03*diffuse));
  colour+=vec3(.34,.42,.52)*limb*day*(.26+.28*diffuse);
  return mix(background,colour,1.-smoothstep(1.-edge,1.+edge,rr));
}
`+skyMat.fragmentShader;
    }
    const skyDome = mesh(scene, skyGeo, skyMat);
    // Open a centred sight through the existing surface renderer. The report
    // suspends time, oxygen, drilling and steering. No second WebGL context.
    function mountJovianViewer(view){
      const dialog=ui.fieldDialog;
      dialog.insertAdjacentHTML('beforeend',`
        <section class="px-orbital-sight" hidden>
          <div class="px-orbital-head"><button type="button" data-jovian-back aria-label="Back to field report">‹ <span>Report</span></button>
            <div><small>${escapeHtml(world.toUpperCase())} · SIMULATION</small><h2>Jupiter</h2></div>
            <button type="button" data-jovian-close aria-label="Close viewer and field report">×</button></div>
          <div class="px-orbital-glass" role="img" aria-label="Jupiter as seen from ${escapeHtml(world)}. Simulated view."></div>
          <div class="px-orbital-foot">
            <div class="px-orbital-reading"><span>Apparent width</span>
              <strong>${(view.angle*360/Math.PI).toFixed(2)}°</strong>
              <span data-jovian-image role="status"></span>
            </div>
            <div class="px-orbital-dial">
              <button type="button" data-zoom-step="-1" aria-label="Zoom out">−</button>
              <input type="range" aria-label="Magnification" min="1" step=".1" value="1">
              <button type="button" data-zoom-step="1" aria-label="Zoom in">+</button>
              <output aria-hidden="true"></output>
            </div>
          </div>
        </section>`);
      const sight=$('.px-orbital-sight'), glass=$('.px-orbital-glass');
      const dial=sight.querySelector('input'), readout=sight.querySelector('output');
      const zoomButtons=sight.querySelectorAll('[data-zoom-step]');
      const back=$('[data-jovian-back]'),close=$('[data-jovian-close]');
      const source=$('[data-jovian-image]');
      let lens,sky,priorScroll=0;
      // Build the calipers only when a mission needs a measurement here.
      const offer=options.scaleJob?.();
      const gauge=offer&&!offer.done&&!offer.readings.includes(body)?mountScale():null;
      function mountScale(){
      const scaleEntry = document.createElement('div');
      scaleEntry.className = 'px-scale-entry';
      scaleEntry.hidden = true;
      scaleEntry.innerHTML = `
        <button type="button" data-scale-start>Measure</button>
        <span class="px-scale-progress" data-scale-progress></span>`;
      const scalePanel = document.createElement('section');
      scalePanel.className = 'px-scale-panel';
      scalePanel.dataset.scalePanel = '';
      scalePanel.setAttribute('aria-label', 'True Scale caliper');
      scalePanel.hidden = true;
      scalePanel.innerHTML = `
        <p class="px-scale-prompt">Match the markers to Jupiter’s edges.</p>
        <div class="px-scale-live">
          <div class="px-scale-control">
            <button type="button" data-scale-step="-1" aria-label="Move markers closer">−</button>
            <input type="range" data-scale-range min="1" max="300" step="1" value="100"
              aria-label="Caliper width" aria-describedby="px-scale-status">
            <button type="button" data-scale-step="1" aria-label="Move markers apart">+</button>
            <output data-scale-output aria-hidden="true">—</output>
          </div>
          <p class="px-scale-status" data-scale-status id="px-scale-status" role="status" aria-live="polite">Move the markers to Jupiter’s edge.</p>
          <div class="px-scale-actions">
            <button type="button" data-scale-back>Zoom</button>
            <button type="button" data-scale-send disabled>Send to Earth</button>
          </div>
        </div>
        <div class="px-scale-result" data-scale-result hidden>
          <p data-scale-result-text role="status" aria-live="polite"></p>
          <button type="button" data-scale-back>Zoom</button>
        </div>`;
      const scaleFoot = sight.querySelector('.px-orbital-foot');
      const scaleHead = sight.querySelector('.px-orbital-head');
      scaleHead.appendChild(scaleEntry);
      scaleFoot.appendChild(scalePanel);
      const scaleStart = scaleEntry.querySelector('[data-scale-start]');
      const scaleProgress = scaleEntry.querySelector('[data-scale-progress]');
      const scaleRange = scalePanel.querySelector('[data-scale-range]');
      const scaleOutput = scalePanel.querySelector('[data-scale-output]');
      const scaleStatus = scalePanel.querySelector('[data-scale-status]');
      const scaleLive = scalePanel.querySelector('.px-scale-live');
      const scaleResult = scalePanel.querySelector('[data-scale-result]');
      const scaleResultText = scalePanel.querySelector('[data-scale-result-text]');
      const scaleSend = scalePanel.querySelector('[data-scale-send]');
      const scaleBackButtons = scalePanel.querySelectorAll('[data-scale-back]');
      const scaleSteps = scalePanel.querySelectorAll('[data-scale-step]');
      const scaleGuides = document.createElement('div');
      scaleGuides.className = 'px-scale-guides';
      scaleGuides.setAttribute('aria-hidden', 'true');
      scaleGuides.hidden = true;
      scaleGuides.innerHTML = `
        <i class="px-scale-edge" data-scale-edge="left"></i>
        <i class="px-scale-edge" data-scale-edge="right"></i>
        <i class="px-scale-bridge"></i>`;
      glass.appendChild(scaleGuides);

      const scaleGauge = { mode: 'idle', target: 0, width: 0, priorZoom: null };
      function refreshScaleOffer(job) {
        const state = job;
        if (!state || state.done) {
          scaleEntry.hidden = true;
          return state;
        }
        const alreadyRead = state.readings.includes(Number(body));
        scaleEntry.hidden = alreadyRead;
        if (alreadyRead) return state;
        scaleProgress.textContent = (state.readings.length + 1) + ' of 2';
        scaleStart.setAttribute('aria-label', 'Measure Jupiter from ' + world + '. Reading ' + (state.readings.length + 1) + ' of 2.');
        return state;
      }

      function updateScaleFeedback() {
        const width = Math.round(Number(scaleRange.value) || 0);
        scaleGauge.width = width;
        // Convert the screen span back to an unmagnified angular diameter.
        const angle=360/Math.PI*Math.atan(width*Math.tan(29*Math.PI/180)/(view.h*Number(dial.value)));
        scaleOutput.textContent = angle.toFixed(2)+'°';
        const tolerance = Math.max(2.5, scaleGauge.target * 0.0125);
        const difference = width - scaleGauge.target;
        const aligned = scaleGauge.target > 0 && Math.abs(difference) <= tolerance;
        const feedback = !scaleGauge.target ? 'Move the markers to Jupiter’s edge.'
          : aligned ? 'Aligned. Send your reading.'
            : difference < 0 ? 'Move the markers apart.' : 'Move the markers closer.';
        if(scaleStatus.textContent!==feedback)scaleStatus.textContent=feedback;
        scaleRange.setAttribute('aria-valuetext', angle.toFixed(2) + ' degrees. ' + feedback);
        scaleSend.disabled = !aligned;
        for (const button of scaleSteps) {
          const step = Number(button.dataset.scaleStep);
          button.disabled = step < 0 ? width <= Number(scaleRange.min) : width >= Number(scaleRange.max);
        }
        return aligned;
      }

      function fitGauge() {
        if (scaleGauge.mode !== 'active') {
          scaleGuides.hidden = true;
          return;
        }
        const bounds = glass.getBoundingClientRect();
        const height = Number(view.h);
        if (!(height > 0) || !(bounds.width > 0) || !(view.angle > 0)) return;
        if (Number(dial.value) !== Number(dial.max)) {
          dial.value = dial.max;
          const label = Number(dial.value).toFixed(1) + '×';
          readout.textContent = label;
          dial.setAttribute('aria-valuetext', label);
          view.dirty = true;
        }
        const zoom = Number(dial.value) || Number(dial.max) || 1;
        const target = height * Math.tan(view.angle) * zoom / Math.tan(29 * Math.PI / 180);
        if (!Number.isFinite(target) || target <= 0) return;
        const ratio = scaleGauge.target > 0 ? scaleGauge.width / scaleGauge.target : body%2 ? 1.13 : 0.72;
        scaleGauge.target = target;
        scaleRange.max = String(Math.max(12, Math.ceil(Math.min(bounds.width-10, target * (body%2 ? 1.22 : 1.38)))));
        scaleRange.min = '1';
        scaleGauge.width = Math.max(1, Math.min(Number(scaleRange.max), Math.round(target * ratio)));
        scaleRange.value = String(scaleGauge.width);
        scaleGuides.style.setProperty('--scale-span', scaleGauge.width + 'px');
        scaleGuides.hidden = false;
        updateScaleFeedback();
      }

      function resetGauge() {
        scaleGauge.mode = 'idle';
        scaleGauge.target = 0;
        scaleGauge.width = 0;
        scaleGauge.priorZoom = null;
        sight.classList.remove('px-scale-active');
        scalePanel.hidden = true;
        scaleLive.hidden = false;
        scaleResult.hidden = true;
        scaleSend.hidden = false;
        scaleGuides.hidden = true;
        dial.disabled = false;
        for (const button of zoomButtons) button.disabled = false;
        refreshScaleOffer(options.scaleJob());
      }

      function finishGauge() {
        scaleGauge.mode = 'idle';
        scaleGauge.target = 0;
        scaleGauge.width = 0;
        scaleGuides.hidden = true;
        scalePanel.hidden = true;
        scaleLive.hidden = false;
        scaleResult.hidden = true;
        scaleSend.hidden = false;
        sight.classList.remove('px-scale-active');
        dial.disabled = false;
        dial.value = String(1+scaleGauge.priorZoom*(Number(dial.max)-1));
        refreshScaleOffer(options.scaleJob());
        fit();
        dial.focus({ preventScroll: true });
      }

      function startGauge() {
        const job = options.scaleJob();
        const state = refreshScaleOffer(job);
        if (!state || state.done || state.readings.includes(Number(body))) return;
        scaleGauge.mode = 'active';
        scaleGauge.target = 0;
        scaleGauge.width = 0;
        scaleGauge.priorZoom=(Number(dial.value)-1)/Math.max(.1,Number(dial.max)-1);
        dial.value = dial.max;
        dial.disabled = true;
        for (const button of zoomButtons) button.disabled = true;
        sight.classList.add('px-scale-active');
        scalePanel.hidden = false;
        scaleLive.hidden = false;
        scaleResult.hidden = true;
        scaleSend.hidden = false;
        scaleStatus.textContent = 'Move the markers to Jupiter’s edge.';
        fit();
        scaleRange.focus({ preventScroll: true });
      }

      function submitGauge() {
        if (scaleGauge.mode !== 'active' || !updateScaleFeedback()) return;
        if (typeof options.scaleJob !== 'function') {
          scaleStatus.textContent = 'Reading not saved. Try again.';
          scaleSend.disabled = false;
          return;
        }
        let saved;
        try { saved = options.scaleJob(body); }
        catch (_) { saved = null; }
        if (!saved) {
          scaleStatus.textContent = 'Reading not saved. Try again.';
          scaleSend.disabled = false;
          return;
        }
        scaleGauge.mode = 'confirm';
        scaleGuides.hidden = true;
        scaleLive.hidden = true;
        scaleResult.hidden = false;
        scaleSend.hidden = true;
        if (saved.done) {
          scaleResultText.textContent = 'Sol Reyes · Both views received. I’ll fit your 1.10 s scanner in orbit.';
        } else {
          scaleResultText.textContent = 'Dr Cole · 1 of 2 received. Return to orbit and measure from a different moon.';
        }
        fit();
        scaleBackButtons[1].focus({ preventScroll: true });
      }

      addListener(scaleStart, 'click', startGauge);
      addListener(scaleRange, 'input', () => {
        scaleGauge.width = Number(scaleRange.value) || 0;
        scaleGuides.style.setProperty('--scale-span', scaleGauge.width + 'px');
        updateScaleFeedback();
      });
      for (const button of scaleSteps) addListener(button, 'click', () => {
        const next = Number(scaleRange.value) + Number(button.dataset.scaleStep);
        scaleRange.value = String(Math.max(Number(scaleRange.min), Math.min(Number(scaleRange.max), next)));
        scaleGauge.width = Number(scaleRange.value);
        scaleGuides.style.setProperty('--scale-span', scaleGauge.width + 'px');
        updateScaleFeedback();
      });
      addListener(scaleSend, 'click', submitGauge);
      for (const button of scaleBackButtons) addListener(button, 'click', finishGauge);

      return {resetGauge,fitGauge};
      }

      function adjust(){
        const label=Number(dial.value).toFixed(1)+'×';
        readout.textContent=label;
        dial.setAttribute('aria-valuetext',label);
        zoomButtons[0].disabled=Number(dial.value)<=1;
        zoomButtons[1].disabled=Number(dial.value)>=Number(dial.max);
        view.dirty=true;
        gauge?.fitGauge();
      }
      function fit(){
        // Use one focal length for both axes. The maximum zoom leaves
        // space around the equatorial limb even on a short wide phone.
        const box=glass.getBoundingClientRect();
        const width=renderer.domElement.clientWidth,height=renderer.domElement.clientHeight;
        if(!box.width||!box.height||!width||!height)return;
        const fill=Math.min(box.width,box.height)*.82;
        const normal=height/Math.tan(29*Math.PI/180);
        const max=Math.max(1,Math.floor(10*fill/(normal*Math.tan(view.angle)))/10);
        const fraction=view.fitted?(Number(dial.value)-1)/Math.max(.1,Number(dial.max)-1):1;
        dial.max=String(max);
        dial.value=String(1+(max-1)*fraction);
        view.fitted=true;
        view.cx=box.x+box.width*.5;
        view.cy=box.y+box.height*.5;
        view.w=width;view.h=height;
        adjust();
      }
      function leave(restore){
        if(!view.open)return;
        view.open=false;
        root.classList.remove('jovianSight');
        sight.hidden=true;
        dialog.setAttribute('aria-label','Field report');
        if(!restore||disposed||!dialog.open)return;
        drawSurface();
        const button=ui.reportBody.querySelector('[data-jovian-view]');
        ui.reportBody.scrollTop=priorScroll;
        button?.focus({preventScroll:true});
      }
      addListener(ui.reportBody,'click',e=>{
        if(!e.target.closest('[data-jovian-view]')||!dialog.open||disposed||view.open)return;
        if(!lens){
          lens=new T.PerspectiveCamera(58,1,.06,310);
          lens.lookAt(view.axis);
          sky=new T.Scene();
          sky.add(new T.Mesh(skyGeo,skyMat));
        }
        priorScroll=ui.reportBody.scrollTop;
        view.open=true;
        view.fitted=false;
        root.classList.add('jovianSight');
        sight.hidden=false;
        gauge?.resetGauge();
        dialog.setAttribute('aria-label','Jupiter viewer');
        fit();
        dial.focus({preventScroll:true});
      });
      addListener(back,'click',()=>leave(true));
      addListener(close,'click',closeFieldReport);
      addListener(dialog,'cancel',e=>{
        if(view.open){e.preventDefault();leave(true);}
      });
      addListener(dialog,'close',()=>leave(false));
      addListener(dial,'input',adjust);
      for(const button of zoomButtons)addListener(button,'click',()=>{
        dial.value=String(Number(dial.value)+Number(button.dataset.zoomStep));
        adjust();
        if(button.disabled)dial.focus({preventScroll:true});
      });
      function resized(){if(view.open){view.refit=true;view.dirty=true;}}
      addListener(window,'resize',resized);
      addListener(document,'visibilitychange',resized);
      view.draw=()=>{
        const canvas=renderer.domElement;
        if(view.refit||view.bw!==canvas.width||view.bh!==canvas.height){
          view.refit=false;
          view.bw=canvas.width;view.bh=canvas.height;
          fit();
        }
        if(!view.dirty||!view.w||!view.h)return;
        view.dirty=false;
        source.textContent=view.ready.value>0?'Hubble · 2015':view.ready.value<0?'Model only':'Loading map';
        lens.zoom=Number(dial.value);
        lens.setViewOffset(view.w,view.h,view.w/2-view.cx,view.h/2-view.cy,view.w,view.h);
        view.inspect.value=true;
        try{
          renderer.clear(true,true,true);
          renderer.render(sky,lens);
        }finally{view.inspect.value=false;}
      };
    }
    if(optics)mountJovianViewer(optics);
    // Draw the dome after opaque objects so only the open sky is shaded.
    skyDome.renderOrder=2;
    skyDome.frustumCulled = false;
    // These local light and sky colors are simulated for play. They do not alter
    // the HiRISE elevation or single-band radiance inputs.
    scene.add(new T.HemisphereLight(coreVisual?coreVisual.skyHorizon:remote?0xb6ccef:0xf2f0e9,icy?0xb5ced9:remote?0x8b8791:0xa8755d,coreWorld&&coreVisual.atmosphere>0?1.1:icy?1.03:remote?.68:1.26));
    const keyLight = new T.DirectionalLight(coreTerrain==='venus'?0xffdfad:coreTerrain==='titan'?0xffd0a0:remote?0xfffbf4:0xfff4e7,icy?2.45:remote?3.74:3.32);
    keyLight.position.copy(solar).multiplyScalar(44);
    scene.add(keyLight);

    // Reuse the astronaut contact texture. Red holds the lander silhouette,
    // green the astronaut's radial mask and blue the landing pad occlusion.
    // The light direction is fixed for this flight. Only the ramp moves
    // independently of the hull. Its projected axis changes as it folds.
    const maskSize=128, maskSpan=12, maskScale=maskSize/maskSpan;
    const padPixels=new Uint8Array(maskSize*maskSize*4);
    const shadowMap=texture(new T.DataTexture(padPixels,maskSize,maskSize));
    shadowMap.minFilter=T.LinearMipmapLinearFilter;
    shadowMap.magFilter=T.LinearFilter;
    shadowMap.generateMipmaps=true;
    const solarX=solar.x/solar.y,solarZ=solar.z/solar.y;
    const padProjection=new T.Vector4(shipAt.x,shipAt.z,solarX,solarZ);
    const deckProjection=new T.Vector4();
    // The lander uses red and blue. Green is the shadow mask for meshes.
    // Reuse spare alpha for ground contacts beyond the fixed 56 m map.
    // Each eight metre step shifts by 64 whole texels to avoid shimmer.
    const chipContact=new T.Vector3();
    function projectChipContacts(cx,cz){
      chipContact.set(cx,cz,0);
      if(Math.max(Math.abs(cx),Math.abs(cz))<20)return;
      const scale=maskSize/16, m=pebbles.instanceMatrix.array;
      for(let k=3;k<padPixels.length;k+=4)padPixels[k]=0;
      for(let n=0;n<pebbles.count;n++){
        const k=n*16, x=m[k+12],z=m[k+14];
        if(Math.max(Math.abs(x),Math.abs(z))<27.95||Math.abs(x-cx)>8.3||Math.abs(z-cz)>8.3)continue;
        const r=Math.hypot(m[k+8],m[k+9],m[k+10])*.15;
        if(r<.03)continue;
        const u=(x-cx+8-r*.46*solar.x/solar.y)*scale-.5;
        const v=(z-cz+8-r*.46*solar.z/solar.y)*scale-.5;
        const a=Math.max(.88,scale*r*1.68),b=Math.max(.8,scale*r*1.42);
        for(let j=Math.max(1,Math.floor(v-b));j<=Math.min(maskSize-2,v+b);j++){
          for(let i=Math.max(1,Math.floor(u-a));i<=Math.min(maskSize-2,u+a);i++){
            const w=((u-i)/a)**2+((v-j)/b)**2;
            if(w>=1)continue;
            const p=4*(j*maskSize+i)+3;
            padPixels[p]=Math.max(padPixels[p],Math.min(174,1800*r)*(1-smoothRamp((w-.26)/.74)));
          }
        }
        chipContact.z=1;
      }
      if(chipContact.z)shadowMap.needsUpdate=true;
    }
    const padLight=new T.Vector2(1,1);
    // Short-range spill from the four bells, in terrain coordinates.
    // This is an artistic illumination model. It uses the existing albedo.
    const enginePool=new T.Vector4(shipAt.x,shipAt.z,0,0);
    palette.shadow = material(new T.MeshBasicMaterial({ alphaMap:shadowMap, transparent:true, depthWrite:false, color:0x020101, toneMapped:false }));
    // Project fixed rock and pebble contacts into one single-channel
    // ground map. The terrain itself receives them, including on slopes.
    const resolution=1024, span=56, ppm=resolution/span;
    const contactPixels=new Uint8Array(resolution*resolution).fill(255);
    function imprint(x,z,rx,rz,height,strength){
      const cx=(x-height*solar.x/solar.y+span*.5)*ppm-.5;
      const cz=(z-height*solar.z/solar.y+span*.5)*ppm-.5;
      const a=Math.max(.9,rx*ppm),b=Math.max(.9,rz*ppm);
      for(let j=Math.max(1,Math.floor(cz-b));j<=Math.min(resolution-2,cz+b);j++){
        for(let i=Math.max(1,Math.floor(cx-a));i<=Math.min(resolution-2,cx+a);i++){
          const q=((i-cx)/a)**2+((j-cz)/b)**2;
          if(q>=1)continue;
          const k=j*resolution+i;
          contactPixels[k]=Math.min(contactPixels[k],255-strength*(1-smoothRamp((q-.22)/.78)));
        }
      }
    }
    // Each row spans one convex part. The tangent plane accounts for
    // slopes under fixed rocks. The lander uses the actual receiver height
    // in the terrain shader instead, so the same mask works during flight.
    function shadowProjector(size){
      const left=new Float32Array(size),right=new Float32Array(size);
      const a=new T.Vector3(),b=new T.Vector3(),c=new T.Vector3();
      let first,last;
      function edge(p,q){
        if(p.z>q.z){const t=p;p=q;q=t;}
        if(q.z-p.z<1e-5)return;
        const start=Math.max(1,Math.ceil(p.z)),end=Math.min(size-2,Math.floor(q.z));
        if(start>end)return;
        const slope=(q.x-p.x)/(q.z-p.z);
        first=Math.min(first,start);last=Math.max(last,end);
        for(let j=start;j<=end;j++){
          const u=p.x+slope*(j-p.z);
          left[j]=Math.min(left[j],u);right[j]=Math.max(right[j],u);
        }
      }
      return function raster(g,m,x,z,scale,gx,gz,base,pixels,lander,start=0,stop=0){
        const pos=g.attributes.position,indices=g.index;
        const count=stop||(indices?indices.count:pos.count);
        const denom=Math.max(.35,1-gx*solarX-gz*solarZ);
        function project(v,i){
          v.fromBufferAttribute(pos,indices?indices.getX(i):i).applyMatrix4(m);
          const height=v.y-base-(v.x-m.elements[12])*gx-(v.z-m.elements[14])*gz;
          const drop=Math.max(0,height)/denom;
          v.x=(v.x-drop*solarX-x)*scale-.5;
          v.z=(v.z-drop*solarZ-z)*scale-.5;
          return height;
        }
        left.fill(size);right.fill(-1);first=size;last=-1;
        for(let i=start;i<count;i+=3){
          const h0=project(a,i),h1=project(b,i+1),h2=project(c,i+2);
          if(Math.max(h0,h1,h2)<0)continue;
          edge(a,b);edge(b,c);edge(c,a);
        }
        for(let j=first;j<=last;j++){
          const start=Math.max(1,Math.floor(left[j])),end=Math.min(size-2,Math.ceil(right[j]));
          for(let i=start;i<=end;i++){
            const coverage=clamp(.5+Math.min(i-left[j],right[j]-i),0,1);
            const n=j*size+i;
            if(lander)pixels[n*4]=Math.max(pixels[n*4],255*coverage);
            else pixels[n]=Math.min(pixels[n],255-183*coverage);
          }
        }
      };
    }
    function projectBoulders(){
      const raster=shadowProjector(resolution),m=new T.Matrix4();
      for(const batch of rockBatches){
        for(let k=0;k<batch.count;k++){
          batch.getMatrixAt(k,m);
          const x=m.elements[12],z=m.elements[14];
          const gx=meshHeight(x+.5,z)-meshHeight(x-.5,z);
          const gz=meshHeight(x,z+.5)-meshHeight(x,z-.5);
          raster(batch.geometry,m,-span*.5,-span*.5,ppm,gx,gz,meshHeight(x,z),contactPixels,false);
        }
      }
    }
    projectBoulders();
    for(const rock of rockRecords){
      imprint(rock.x,rock.z,rock.scaleX*1.23,rock.scaleZ*1.23,0,118);
    }
    for(let i=0;i<pebbleBaseCount;i++){
      const m=pebbles.instanceMatrix.array,k=i*16;
      const r=Math.hypot(m[k+8],m[k+9],m[k+10])*.15;
      if(r>.022)imprint(m[k+12],m[k+14],r*1.55,r*1.3,r*.45,Math.min(152,2000*r));
    }
    imprint(deposit.x,deposit.z,2.4,1.72,.14,158);
    const contactMap=texture(new T.DataTexture(contactPixels,resolution,resolution,T.RedFormat));
    contactMap.minFilter=T.LinearMipmapLinearFilter;
    contactMap.magFilter=T.LinearFilter;
    contactMap.generateMipmaps=true;
    contactMap.repeat.setScalar(terrainSize/span);
    contactMap.offset.setScalar(.5-.5*terrainSize/span);
    contactMap.needsUpdate=true;
    ground.material.aoMap=contactMap;
    ground.material.onBeforeCompile=shader=>{
      // Use just two filtered samples. Read the second exposure in a
      // rotated ground plane so the contrast follows the same outcrop
      // when seen from either side. Slope and dust change the weights.
      shader.uniforms.padMask={value:shadowMap};
      shader.uniforms.chipContact={value:chipContact};
      shader.uniforms.padProjection={value:padProjection};
      shader.uniforms.deckProjection={value:deckProjection};
      shader.uniforms.padLight={value:padLight};
      shader.uniforms.enginePool={value:enginePool};
      shader.uniforms.terrainJoin={value:terrainJoin};
      shader.vertexShader='uniform vec4 padProjection; varying vec4 vGroundField; uniform vec3 terrainJoin; varying vec3 vJoin;\n'+shader.vertexShader.replace('#include <begin_vertex>',`
        #include <begin_vertex>
        // Distance beyond the 112 m square along each sector. The last
        // ring is 96.18 m beyond that square, including on the diagonals.
        vec2 span=abs(position.xz);
        float rimDistance=length(span)*(1.-56./max(56.,max(span.x,span.y)));
        // Spread the colour change across the apron during flight.
        vJoin=terrainJoin*smoothstep(54.-48.*terrainJoin.z,91.,rimDistance);
        vGroundField=vec4(1.-abs(normal.y),color.r-color.b,
          position.xz-padProjection.xy-position.y*padProjection.zw);
      `);
      shader.fragmentShader=`
        varying vec4 vGroundField;
        varying vec3 vJoin;
        uniform vec4 deckProjection;
        uniform vec2 padLight;
        uniform vec4 enginePool;
        uniform sampler2D padMask;
        uniform vec3 chipContact;
      `+shader.fragmentShader.replace('#include <map_fragment>',`
        mat2 spin=mat2(.8,-.6,.6,.8);
        vec2 valley=(vMapUv-vec2(.5*112./${regolithSpan}))*${regolithSpan};
        float ridge=smoothstep(8.,28.,length(valley));
        vec4 bed=texture2D(map,vMapUv);
        float rock=smoothstep(.012,.19,vGroundField.x+.48*(.22-vGroundField.y));
        // The existing vertex colours already carry broad dust drifts
        // and strata. Offset only the coarse sample. Keep the surveyed
        // heights and shadow coordinates fixed to the terrain.
        float drift=clamp((vColor.r-.22)*3.,-.46,.46);
        float joinDetailWeight=vJoin.z;
        vec2 gravelUv=spin*vMapUv*.148+drift*(1.-joinDetailWeight)*vec2(.09,-.06);
        vec4 gravel=texture2D(map,gravelUv);
        float cut=gravel.a-.5;
        float rubble=(gravel.r-.5)*(.26+.24*rock);
        float grit=(bed.r-.5)*1.1+rubble+cut*(.10+rock*.54+ridge*.31)+.09*drift;
        float gain=clamp(1.+grit-max(0.,-cut-.08)*(.12+.18*rock),.49,1.52);
        float mineral=clamp(.46+1.25*vGroundField.y+.20*cut+.12*drift,0.,1.);
        vec3 dustTint=vec3(1.035,1.002,.955);
        vec3 oxideTint=vec3(1.072,.981,.884);
        vec3 soilTint=mix(dustTint,oxideTint,mineral);
        soilTint=mix(soilTint,vec3(.84,.84,.87),rock*.74);
        diffuseColor.rgb*=gain*soilTint;
      `).replace('#include <color_fragment>',`
        #include <color_fragment>
        diffuseColor.rgb=mix(diffuseColor.rgb,vec3(.263,.138,.083),vJoin.x);
        // Keep a faint, registered coarse-grain signal through the airborne join.
        diffuseColor.rgb*=1.+dot(gravel.ra-.5,vec2(.24,.28))*joinDetailWeight;
      `).replace('#include <fog_fragment>',`
        #include <fog_fragment>
        // Add a small dust-scatter lift to the distant ridge band. The
        // near ground and the measured Gale tint stay unchanged.
        float ridgeAir=${remote?'0.':'.32'}*smoothstep(45.,150.,vFogDepth);
        float airWeight=mix(ridgeAir,1.,vJoin.y);
        gl_FragColor.rgb=mix(gl_FragColor.rgb,fogColor,airWeight);
      `).replace('#include <roughnessmap_fragment>',`
        float roughnessFactor=clamp(roughness-.068*rock-.115*grit,.76,1.);
      `).replace('#include <normal_fragment_maps>',`
        // The two packed slopes encode flat ground as 128. Rotate the
        // coarse slope back to the field axes and project the combined
        // perturbation onto the local terrain tangent plane.
        const vec2 flatSlope=vec2(128./255.);
        vec2 slope=(bed.gb-flatSlope)*1.46+((gravel.gb-flatSlope)*spin)*(.48+.53*rock);
        vec3 grainNormal=mat3(viewMatrix)*vec3(slope.x,0.,slope.y);
        grainNormal-=normal*dot(normal,grainNormal);
        normal=normalize(normal+grainNormal*(1.-vJoin.x));
      `);
      // This baked map also contains the cast shadow from the direct sun.
      shader.fragmentShader=shader.fragmentShader.replace('#include <aomap_fragment>',
        `float shade=texture2D(aoMap,vAoMapUv).r;
        if(chipContact.z>0.){
          vec2 delta=valley-chipContact.xy;
          float edge=max(abs(delta.x),abs(delta.y));
          float contact=texture2D(padMask,.5+delta*(1./16.)).a;
          shade=min(shade,1.-contact*(1.-smoothstep(6.,8.,edge)));
        }
        // This baked mask includes cast shadows. Keep some sky fill in its dark areas.
        // The filtered Curiosity contrast tile supplies a visual proxy for
        // fine crevices. Attenuate sky fill there, leaving the solar beam
        // and the measured elevation mesh independent of the albedo.
        float crevice=smoothstep(.025,.27,.5-bed.r+.24*max(0.,-cut));
        float ambientOcclusion=mix(1.,shade,.68)*(1.-(.20+.13*rock)*crevice*(1.-vJoin.x));
        vec2 localPad=vGroundField.zw;
        vec2 padUv=(localPad+vec2(7.,4.))*(1./${maskSpan}.);
        if(padLight.x>0. && max(abs(padUv.x-.5),abs(padUv.y-.5))<.5){
          vec2 penumbra=texture2D(padMask,padUv).rb;
          // Transform to the deck's projected centreline. The edge
          // softness is in metres and stays fixed through the hinge turn.
          vec2 delta=localPad-deckProjection.xy;
          float t=clamp(delta.x*deckProjection.z,0.,1.);
          vec2 edge=abs(delta-vec2(t/deckProjection.z,t*deckProjection.w));
          float deck=1.-smoothstep(.01,.1,max(edge.x,edge.y-.76));
          float sunBlock=max(deck,penumbra.x)*padLight.x;
          reflectedLight.directDiffuse*=1.-.90*sunBlock;
          reflectedLight.directSpecular*=1.-.90*sunBlock;
          reflectedLight.indirectDiffuse*=1.-.58*penumbra.y*padLight.y;
        }
        reflectedLight.indirectDiffuse*=ambientOcclusion;
        if(enginePool.w>0.){
          vec2 delta=abs(valley-enginePool.xy);
          // Fold into the nearest quadrant. The bells sit on a 0.78 m circle.
          if(max(delta.x,delta.y)<4.){
            vec2 d=delta-vec2(.551543);
            float a=1./(1.+dot(d,d)*enginePool.z);
            float edge=1.-smoothstep(2.45,3.9,max(delta.x,delta.y));
            float light=(a*a+.18*a)*enginePool.w*edge;
            reflectedLight.indirectDiffuse+=diffuseColor.rgb*vec3(1.,.55,.26)*light*(1.-.38*crevice);
          }
        }
        reflectedLight.directDiffuse*=shade;
        reflectedLight.directSpecular*=shade;`);

    };

    if(coreWorld){
      // At altitude, sample the same seeded grain in metres. These two
      // filtered scales stay fixed as the lander moves over the outer mesh.
      const finishGround=ground.material.onBeforeCompile;
      ground.material.onBeforeCompile=shader=>{
        finishGround(shader);
        shader.fragmentShader=shader.fragmentShader.replace('diffuseColor.rgb*=gain*soilTint;',`
          if(cameraPosition.y>25.){
            vec2 strata=texture2D(map,spin*valley*.00056+.37).ra-.5;
            vec2 cracks=texture2D(map,valley*.0034+.013*strata).ra-.5;
            float pattern=dot(strata,vec2(.51,.33))+dot(cracks,vec2(.45,.29));
            gain*=1.+clamp(pattern,-.44,.47)*smoothstep(25.,108.,cameraPosition.y);
          }
          diffuseColor.rgb*=gain*soilTint;`);
      };
      ground.material.customProgramCacheKey=()=>'survey-ground';
    }
    if(bennu){
      // The sky behind a small airless body contains no second projected
      // surface. Both cameras draw the same opaque terrain material.
      const finishGround=ground.material.onBeforeCompile;
      ground.material.onBeforeCompile=shader=>{
        finishGround(shader);
        // Blend out the simulated metre-scale stone colour at altitude.
        // Keep the measured surface normals and broader PolyCam contrast.
        shader.vertexShader=shader.vertexShader.replace('#include <color_vertex>',`
          #include <color_vertex>
          float altitude=smoothstep(22.,112.,cameraPosition.y);
          float localField=1.-smoothstep(54.,96.,max(abs(position.x),abs(position.z)));
          vColor.rgb=mix(vColor.rgb,vec3(.045,.044,.043),.96*altitude*localField);`);
        shader.fragmentShader=shader.fragmentShader
          .replace('#include <fog_fragment>','')
          .replace('diffuseColor.rgb*=gain*soilTint;',`
            // Use physical surface coordinates for both scales. The
            // coarser layer breaks up the regular rays on the aerial mesh.
            float field=texture2D(map,spin*valley*.0092+.41).a-.5;
            float macro=clamp(1.26+1.47*field,.46,1.97);
            diffuseColor.rgb*=gain*mix(soilTint,vec3(.98,1.,1.04),.53)*macro;`);
      };
      ground.material.customProgramCacheKey=()=>'Bennu-altimetry';
    }
    if(icy){
      const finishGround=ground.material.onBeforeCompile;
      ground.material.onBeforeCompile=shader=>{
        finishGround(shader);
        shader.uniforms.siteDetail={value:groundMap};
        shader.uniforms.siteSolar={value:solar};
        if(icy){
          shader.uniforms.galileo=skyMat.uniforms.galileo;
          shader.uniforms.photoReady=skyMat.uniforms.photoReady;
        }
        shader.fragmentShader='uniform vec3 siteSolar;\n'+distantSurface+shader.fragmentShader
          .replace('diffuseColor.rgb*=gain*soilTint;',`
            // Galileo PIA18413 gives broad iron and ice colour changes.
            // Keep the high-resolution simulated frost and broken ridges.
            vec2 sheet=mat2(.93,.368,-.368,.93)*valley;
            vec2 sampleUv=.5+sheet/(156.+2.32*length(sheet));
            vec3 cover=texture2D(galileo,sampleUv).rgb;
            vec3 bands=clamp((cover-vec3(.56,.52,.49))*.94+.99,.57,1.28);
            diffuseColor.rgb*=gain*mix(soilTint,bands,photoReady*.76);`)
          .replace('gl_FragColor.rgb=mix(gl_FragColor.rgb,fogColor,airWeight);',`
            vec3 ray=inverseTransformDirection(-vViewPosition,viewMatrix);
            float fade=smoothstep(78.,137.,length(valley));
            if(fade>0.)gl_FragColor.rgb=mix(gl_FragColor.rgb,
              distantSite(ray,max(.01,cameraPosition.y),siteSolar,vec3(.005,.009,.018)),fade);
          `);
      };
      ground.material.customProgramCacheKey=()=>world+'-ground';
    }
    // Lander, open cargo hatch, ramp and four grounded legs.
    // Mars lander, oriented so local +Z faces world +X.
    if(split)yield;
    const ship = group(scene, shipAt.x, heightAt(shipAt.x, shipAt.z), shipAt.z);
    ship.rotation.y = Math.PI / 2;
    // Register two courses of the hull to the hatch sill and lintel.
    // Preserve the original taper, UV projection and both pressure caps.
    const hullSkin=geometry(new T.CylinderGeometry(1.5,2.05,4.55,48,3));
    const skin=hullSkin.attributes.position, skinUV=hullSkin.attributes.uv;
    const lintel=3.05, sill=1.04, portAngle=Math.PI/8;
    for(let i=0;i<skin.count;i++){
      const y=skin.getY(i);
      if(Math.abs(y)>2.2)continue;
      const h=(y>0?lintel:sill)-3.05;
      const gain=(1.775-h*(.55/4.55))/(1.775-y*(.55/4.55));
      skin.setXYZ(i,skin.getX(i)*gain,h,skin.getZ(i)*gain);
      skinUV.setY(i,.5+h/4.55);
    }
    const retained=[];
    for(let i=0;i<hullSkin.index.count;i+=3){
      const a=hullSkin.index.getX(i),b=hullSkin.index.getX(i+1),c=hullSkin.index.getX(i+2);
      const h=3.05+(skin.getY(a)+skin.getY(b)+skin.getY(c))/3;
      if(h>sill && h<lintel){
        const x=skin.getX(a)+skin.getX(b)+skin.getX(c);
        const z=skin.getZ(a)+skin.getZ(b)+skin.getZ(c);
        if(Math.abs(Math.atan2(x,z))<portAngle)continue;
      }
      retained.push(a,b,c);
    }
    hullSkin.clearGroups();
    hullSkin.setIndex(retained);
    const shipBody=mesh(ship,hullSkin,palette.ship,0,3.05,0);
    // Thermal blankets, viewports, and service bays share one 1024 by 512 atlas.
    // Narrow stamped seams and local paint wear keep the shell readable at distance.
    const hullCanvas = document.createElement('canvas');
    hullCanvas.width = 1024; hullCanvas.height = 512;
    const plate = hullCanvas.getContext('2d');
    const wear = seeded(14083);
    plate.fillStyle = '#4a4e48'; plate.fillRect(0, 0, 1024, 512);
    const rows = [0, 38, 154, 210, 298, 414, 477, 512];
    const finishes = [
      [[200,202,190],[177,181,169],[143,154,145]],
      [[226,222,208],[204,203,190],[167,178,169]],
      [[75,85,82],[54,66,66],[37,47,48]],
      [[222,220,207],[196,199,187],[159,170,161]],
      [[207,207,192],[183,187,173],[143,154,143]],
      [[198,120,78],[163,91,57],[118,65,46]],
      [[82,90,81],[58,67,62],[38,47,44]]
    ];
    const asRGB = (values, drift, warmth) => 'rgb(' + values.map((v,i) =>
      Math.round(Math.max(0,Math.min(255,v+drift+(i===0?warmth:-warmth*.24))))).join(',') + ')';
    const paintPatch = (cx,cy,rx,ry,color) => {
      const lean=(wear()-.5)*rx*.5, crown=(wear()-.5)*ry*.45;
      plate.fillStyle=color; plate.beginPath();
      plate.moveTo(cx-rx,cy+crown);
      plate.quadraticCurveTo(cx-rx*.7,cy-ry,cx+lean,cy-ry*.68);
      plate.quadraticCurveTo(cx+rx*1.12,cy-ry*.3,cx+rx*.78,cy+ry*.22);
      plate.quadraticCurveTo(cx+rx*.48,cy+ry*1.06,cx-rx*.25+lean,cy+ry*.72);
      plate.quadraticCurveTo(cx-rx*1.14,cy+ry*.35,cx-rx,cy+crown);
      plate.closePath(); plate.fill();
    };

    for (let row = 0; row < rows.length - 1; row++) {
      const y = rows[row], h = rows[row+1] - y;
      for (let x = 0; x < 1024; x += 64) {
        const panelTone = wear();
        const drift = (panelTone-.5)*17;
        const warmth = (wear()-.5)*8;
        const tones = finishes[row];
        const tilt = (wear()-.5)*16;
        const middleStop = .46 + wear()*.12;
        const shellGradient = plate.createLinearGradient(x+1+tilt,y+1,x+1-tilt,y+h-1);
        shellGradient.addColorStop(0,asRGB(tones[0],drift,warmth));
        shellGradient.addColorStop(middleStop,asRGB(tones[1],drift,warmth));
        shellGradient.addColorStop(1,asRGB(tones[2],drift,warmth));
        plate.fillStyle = row === 5 ? '#504039' : '#414740';
        plate.fillRect(x,y,64,h);
        plate.fillStyle = shellGradient; plate.fillRect(x+1,y+1,62,h-2);
        plate.fillStyle = 'rgba(239,233,216,.25)'; plate.fillRect(x+2,y+1.2,60,.65);
        plate.fillStyle = 'rgba(39,43,39,.28)'; plate.fillRect(x+2,y+h-1.8,60,.75);
        plate.fillStyle = 'rgba(42,47,43,.14)'; plate.fillRect(x+1,y+2,.65,h-4);

        // Dust blooms and rubbed paint break up the broad panel gradients.
        if (row !== 2 && row !== 6 && h > 26 && panelTone > .22) {
          const marks = panelTone > .82 ? 2 : 1;
          for (let n = 0; n < marks; n++) {
            const rx=8+wear()*10, ry=Math.min(3+wear()*5,h*.2);
            const cx=x+rx+2+wear()*(60-rx*2-4);
            const cy=y+ry+2+wear()*(h-ry*2-4);
            const oxide=row>=4;
            paintPatch(cx,cy,rx,ry,oxide
              ? (wear()<.62?'rgba(139,102,68,.19)':'rgba(213,180,137,.15)')
              : (wear()<.58?'rgba(127,108,80,.16)':'rgba(226,214,183,.14)'));
            if(wear()<.68){
              const scour=oxide?'rgba(247,234,204,.23)':'rgba(250,244,222,.25)';
              paintPatch(cx+(wear()-.5)*rx*.24,cy+(wear()-.5)*ry*.34,rx*.48,ry*.58,scour);
            }
          }
        }
        if(row===5 && panelTone>.2){
          plate.fillStyle='rgba(70,50,37,.18)'; plate.fillRect(x+2,y+h-2.8,60,2.8);
          const depositWidth=18+wear()*27, depositX=x+3+wear()*(61-depositWidth);
          plate.fillStyle='rgba(77,53,38,.26)'; plate.fillRect(depositX,y+h-4.2,depositWidth,2.6);
          plate.fillStyle='rgba(229,194,148,.18)';
          plate.fillRect(depositX+wear()*Math.max(1,depositWidth-8),y+h-5,5+wear()*4,.7);
        }

        if (row === 1 || row === 3 || row === 6) for (const dx of [7,57]) {
          const bx=x+dx, by=y+h*.5+(panelTone-.5)*2;
          if(wear()<(row===6?.7:.62)){
            const sweep=(wear()-.5)*3.6, run=(2.8+wear()*7.5)*(row===6?.75:1);
            plate.strokeStyle=row===6?'rgba(217,185,140,.43)':'rgba(112,89,61,.42)';
            plate.lineWidth=.48+wear()*.42;
            plate.beginPath(); plate.moveTo(bx,by+1.5);
            plate.quadraticCurveTo(bx+sweep,by+2+run*.38,bx+sweep*1.6,by+1.8+run);
            plate.stroke();
          }
          plate.fillStyle='#454d47a0'; plate.beginPath(); plate.arc(bx,by,2,0,Math.PI*2); plate.fill();
          plate.fillStyle='#c4c5b8'; plate.beginPath(); plate.arc(bx,by,1.15,0,Math.PI*2); plate.fill();
          plate.fillStyle='#677068'; plate.fillRect(bx-.65,by-.2,1.3,.4);
        }

        if (row === 2) {
          // The glass rectangles stay registered at x+12..52 and y+8..48.
          const viewIndex=x/64;
          const tint=viewIndex%3;
          plate.fillStyle='#151d1d'; plate.fillRect(x+7,y+4,50,h-8);
          plate.fillStyle='#768079'; plate.fillRect(x+8,y+5,48,1);
          plate.fillStyle='#1b2526'; plate.fillRect(x+9,y+6,46,h-12);
          const glass=plate.createLinearGradient(x+12,y+8,x+51,y+h-8);
          if(tint===0){glass.addColorStop(0,'#28464a');glass.addColorStop(.48,'#1c3539');glass.addColorStop(1,'#10191d');}
          else if(tint===1){glass.addColorStop(0,'#2a4446');glass.addColorStop(.48,'#1d3438');glass.addColorStop(1,'#10191d');}
          else {glass.addColorStop(0,'#223e43');glass.addColorStop(.48,'#193137');glass.addColorStop(1,'#0e171b');}
          plate.fillStyle=glass; plate.fillRect(x+12,y+8,40,h-16);
          plate.fillStyle='#080e12'; plate.fillRect(x+12,y+h-10,40,1.5);
          plate.fillStyle='#d6d0c0';
          for(const boltX of [x+10,x+54]) for(const boltY of [y+8,y+h-8]) {
            plate.beginPath(); plate.arc(boltX,boltY,1.05,0,Math.PI*2); plate.fill();
          }
        } else if (row === 4 && x % 128 === 0) {
          // Flush utility covers have a narrow gasket and a soft lower contact shadow.
          const serviceVariant=Math.floor(x/128)%4;
          plate.fillStyle='#414943'; plate.fillRect(x+6,y+16,52,76);
          const service=plate.createLinearGradient(x+8,y+18,x+55,y+90);
          service.addColorStop(0,serviceVariant%2?'#a1a397':'#979b90');
          service.addColorStop(.22,'#747a73'); service.addColorStop(1,'#535d59');
          plate.fillStyle=service; plate.fillRect(x+8,y+18,48,72);
          plate.fillStyle='rgba(237,232,215,.42)'; plate.fillRect(x+9,y+18,46,.65);
          plate.fillStyle='rgba(28,34,32,.36)'; plate.fillRect(x+9,y+89,47,1.15);
          plate.fillStyle='#343d3b'; plate.fillRect(x+10,y+20,44,39);
          plate.fillStyle='#858d85'; plate.fillRect(x+11,y+21,42,1);
          plate.fillStyle='#26302f'; plate.fillRect(x+12,y+23,40,33);
          if(serviceVariant===0 || serviceVariant===2) {
            for(let j=0;j<(serviceVariant===0?6:4);j++) {
              const ventY=y+25+j*(serviceVariant===0?5:7);
              plate.fillStyle='#b0b5a8'; plate.fillRect(x+14,ventY,36,1);
              plate.fillStyle='rgba(52,59,54,.46)'; plate.fillRect(x+14,ventY+1.5,36,1.15);
            }
            plate.fillStyle='rgba(139,106,71,.30)'; plate.fillRect(x+13,y+54.5,39,1.8);
          } else {
            plate.fillStyle='#182120'; plate.fillRect(x+14,y+25,16,26);
            plate.fillStyle='#a0a99d'; plate.fillRect(x+15,y+26,1,24);
            plate.fillStyle='#303938'; plate.fillRect(x+17,y+28,11,20);
            plate.fillStyle='#b2b7a8';
            for(let j=0;j<4;j++) plate.fillRect(x+34+j*4,y+27,1,23);
            plate.fillStyle='rgba(143,109,73,.29)'; plate.fillRect(x+14,y+52,39,1.8);
            plate.fillStyle='#c1a271'; plate.beginPath(); plate.arc(x+19,y+35,2,0,Math.PI*2); plate.fill();
            plate.fillStyle='#202a28'; plate.beginPath(); plate.arc(x+19,y+35,1,0,Math.PI*2); plate.fill();
          }
          plate.fillStyle='#273331'; plate.fillRect(x+11,y+64,42,15);
          plate.fillStyle='#dc9465'; plate.fillRect(x+13,y+66,4,2.5);
          plate.fillStyle='#c6c9bd'; plate.font='bold 7px monospace';
          plate.fillText(['HX-07','P-12','R-04','C-09'][serviceVariant],x+19,y+76);
          plate.fillStyle='#aeb4a9';
          for(const sx of [x+11,x+53]) for(const sy of [y+21,y+87]) {
            plate.beginPath(); plate.arc(sx,sy,1,0,Math.PI*2); plate.fill();
          }
          plate.fillStyle='#414943'; plate.fillRect(x+45,y+69,5,2);
          plate.fillStyle='#d4d0c1'; plate.fillRect(x+46,y+69,3,1);
        } else if (row === 1 && x % 512 === 0) {
          plate.fillStyle='#46544e'; plate.font='bold 12px sans-serif'; plate.fillText('ASTER',x+7,y+47);
          plate.fillStyle='#c8754d'; plate.fillRect(x+8,y+55,40,2.5);
          plate.fillStyle='#46514c'; plate.font='bold 7px monospace'; plate.fillText('PV-04',x+8,y+72);
          plate.fillStyle='rgba(236,231,214,.40)'; plate.fillRect(x+7,y+36,48,.8);
          plate.fillStyle='#c8754d'; plate.fillRect(x+48,y+42,2,11);
        } else if (row === 1 && x % 128 === 0) {
          plate.fillStyle='#444d48'; plate.fillRect(x+7,y+39,50,28);
          plate.fillStyle='#778078'; plate.fillRect(x+8,y+40,48,1);
          plate.fillStyle='#343d3b'; plate.fillRect(x+9,y+41,46,24);
          plate.fillStyle='#c9c9bb'; plate.font='bold 8px monospace';
          plate.fillText(['H-11','T-08','P-03','S-16'][(x/128)%4],x+12,y+52);
          plate.fillStyle='#d08a5c'; plate.fillRect(x+12,y+57,31,1.5);
          plate.fillStyle='#a7aea2';
          for(const sx of [x+11,x+53]) plate.fillRect(sx,y+44,1.2,1.2);
        }
      }
    }

    // Dust builds near the lower skirt. Short clustered scuffs keep the rest sparse.
    const dustVeil=plate.createLinearGradient(0,350,0,512);
    dustVeil.addColorStop(0,'rgba(161,126,88,0)');
    dustVeil.addColorStop(.56,'rgba(166,130,92,.035)');
    dustVeil.addColorStop(1,'rgba(198,158,115,.13)');
    plate.fillStyle=dustVeil; plate.fillRect(0,350,1024,162);
    const scuffY = () => {
      const zone=wear();
      if(zone<.22) return 42+wear()*104;
      if(zone<.58) return 216+wear()*190;
      return 418+wear()*88;
    };
    for(let cluster=0;cluster<13;cluster++){
      const cx=wear()*1024, cy=scuffY(), count=3+Math.floor(wear()*4);
      for(let mark=0;mark<count;mark++){
        const sx=cx+(wear()-.5)*34, sy=cy+(wear()-.5)*16;
        const length=1.6+wear()*5.2;
        plate.strokeStyle=wear()<.58?'rgba(248,239,215,.43)':'rgba(91,73,53,.38)';
        plate.lineWidth=.42+wear()*.42;
        plate.beginPath(); plate.moveTo(sx,sy); plate.lineTo(sx+length,sy+(wear()-.5)*1.8); plate.stroke();
      }
    }
    for(let i=0;i<54;i++){
      const sx=wear()*1024, sy=scuffY(), length=.8+wear()*2.5;
      plate.fillStyle=wear()<.52?'rgba(69,59,47,.30)':'rgba(245,235,211,.32)';
      plate.fillRect(sx,sy,length,.45+wear()*.45);
    }

    // Narrow soft contact shade sits under each rib, except across the hatch gap.
    for(const ribX of [128,256,384,512,640,768,896]){
      const ribShade=plate.createLinearGradient(ribX-7,0,ribX+7,0);
      ribShade.addColorStop(0,'rgba(35,41,38,0)');
      ribShade.addColorStop(.30,'rgba(38,44,40,.12)');
      ribShade.addColorStop(.50,'rgba(25,31,29,.34)');
      ribShade.addColorStop(.70,'rgba(38,44,40,.13)');
      ribShade.addColorStop(1,'rgba(35,41,38,0)');
      plate.fillStyle=ribShade; plate.fillRect(ribX-7,38,14,439);
    }

    // Soft, varied occlusion follows the collars and lower shell joints.
    for(const [y,height,opacity] of [[5,5,.19],[129,6,.15],[152,4,.18],[296,5,.21],[357,4,.16],[471,6,.23]]){
      const contact=plate.createLinearGradient(0,y-height*.55,0,y+height*.65);
      contact.addColorStop(0,'rgba(39,45,41,0)');
      contact.addColorStop(.42,'rgba(38,44,40,'+(opacity*.55)+')');
      contact.addColorStop(.68,'rgba(31,37,34,'+opacity+')');
      contact.addColorStop(1,'rgba(39,45,41,0)');
      plate.fillStyle=contact; plate.fillRect(0,y-height*.55,1024,height*1.2);
    }
    const plating=texture(new T.CanvasTexture(hullCanvas));
    plating.colorSpace=T.SRGBColorSpace;
    plating.anisotropy=4;
    shipBody.material=material(new T.MeshStandardMaterial({
      map:plating,metalness:.08,roughness:.79
    }));
    shipBody.material.onBeforeCompile=shader=>{
      shader.uniforms.sitePanorama={value:visorEnvironment};
      // The Vector3 stays linked to the lander and updates as it descends or rises.
      shader.uniforms.shipPosition={value:ship.position};
      // Both meshes share one shader. A point on the tapered wall has
      // radius + slope*y = 1.775 m. On the dome this stays below 1.52 m.
      // Compute the seam direction once per vertex in view space.
      shader.vertexShader='varying vec4 vHullEdge;\n'+shader.vertexShader.replace(
        '#include <begin_vertex>',`#include <begin_vertex>
          float wall=step(1.64,length(position.xz)+position.y*(.55/4.55))
                    *(1.-step(.9,abs(normal.y)));
          vHullEdge=vec4(normalMatrix*vec3(normal.z,0.,-normal.x),wall);`);
      shader.fragmentShader='uniform sampler2D sitePanorama; uniform vec3 shipPosition;\n'
        +'varying vec4 vHullEdge;\n'+shader.fragmentShader;
      // Keep painted panel roughness and metal response tied to the existing atlas.
      shader.fragmentShader=shader.fragmentShader.replace('#include <roughnessmap_fragment>',`
        #include <roughnessmap_fragment>
        float atlasY=1.0-vMapUv.y;
        float panelU=fract(vMapUv.x*16.0);
        float paneX=smoothstep(12.0/64.0-0.010,12.0/64.0+0.010,panelU)
          *(1.0-smoothstep(52.0/64.0-0.010,52.0/64.0+0.010,panelU));
        float paneY=smoothstep(162.0/512.0,166.0/512.0,atlasY)
          *(1.0-smoothstep(198.0/512.0,202.0/512.0,atlasY));
        float hullGlass=paneX*paneY*vHullEdge.w;
        float copperBand=vHullEdge.w*smoothstep(410.0/512.0,418.0/512.0,atlasY)
          *(1.0-smoothstep(472.0/512.0,480.0/512.0,atlasY));
        float serviceZone=vHullEdge.w*smoothstep(294.0/512.0,302.0/512.0,atlasY)
          *(1.0-smoothstep(410.0/512.0,418.0/512.0,atlasY))
          *(1.0-step(0.5,mod(floor(vMapUv.x*16.0),2.0)));
        float albedoShade=dot(diffuseColor.rgb,vec3(0.2126,0.7152,0.0722));
        float panelWear=clamp(0.55-albedoShade,0.0,1.0);
        float panelColumn=mod(floor(vMapUv.x*16.0),3.0);
        float hullRoughness=clamp(0.76+0.10*panelWear+0.025*panelColumn,0.72,0.91);
        hullRoughness=mix(hullRoughness,0.64,serviceZone);
        hullRoughness=mix(hullRoughness,0.53,copperBand);
        roughnessFactor=mix(hullRoughness,0.15,hullGlass);
      `);
      shader.fragmentShader=shader.fragmentShader.replace('#include <metalnessmap_fragment>',`
        #include <metalnessmap_fragment>
        metalnessFactor=clamp(0.07+0.34*copperBand+0.13*serviceZone,0.0,0.46);
        metalnessFactor=mix(metalnessFactor,0.015,hullGlass);
      `);
      // The atlas repeats 64-pixel panels. A shallow UV bevel adds edge normals
      // on the cylindrical wall while geometry normals mask end faces and cap.
      shader.fragmentShader=shader.fragmentShader.replace('#include <normal_fragment_maps>',`
        #include <normal_fragment_maps>
        float panelEdge=min(panelU,1.0-panelU);
        // At grazing angles and in long shots the seam is sub-pixel.
        // Filter the slope before the edge can shimmer.
        float bevel=(1.-smoothstep(.005,.045,panelEdge))*
          (1.-smoothstep(.018,.12,fwidth(vMapUv.x*16.)));
        normal=normalize(normal+vHullEdge.xyz*(vHullEdge.w*.18*sign(panelU-.5)*bevel));
      `);
      shader.fragmentShader=shader.fragmentShader.replace('#include <opaque_fragment>',`
        vec3 eyeDirection=normalize(vViewPosition);
        float edgeFresnel=pow(1.0-clamp(dot(eyeDirection,normal),0.0,1.0),5.0);
        float siteAltitudeFade=1.0-smoothstep(12.0,120.0,max(shipPosition.y,0.0));
        float metalReflectionWeight=copperBand*(0.18+0.08*edgeFresnel)*siteAltitudeFade;
        if(hullGlass*siteAltitudeFade>0.002||metalReflectionWeight>0.002){
          // The tapered hull leans further than the window. Give the glass
          // its own vertical and a shallow bow across the pressure seal.
          vec3 windowNormal=normal;
          if(hullGlass>.002){
            float bow=clamp((180./512.-atlasY)*1.06,-.045,.045);
            windowNormal=normalize(normal+viewMatrix[1].xyz*(bow-.083));
          }
          vec3 reflectedView=reflect(-eyeDirection,windowNormal);
          vec3 reflectedWorld=normalize((vec4(reflectedView,0.0)*viewMatrix).xyz);
          vec2 siteUv=vec2(atan(reflectedWorld.z,reflectedWorld.x),
            asin(clamp(reflectedWorld.y,-1.0,1.0)))*vec2(0.15915494,0.31830989)+0.5;
          float reflectionLod=mix(0.30+1.15*roughnessFactor,0.08,hullGlass);
          vec3 siteLight=textureLod(sitePanorama,siteUv,reflectionLod).rgb;
          if(hullGlass>0.002){
            float paneCos=clamp(dot(eyeDirection,windowNormal),0.0,1.0);
            float glassFresnel=0.205+0.795*pow(1.0-paneCos,5.0);
            vec3 paneRight=normalize(vHullEdge.xyz);
            vec3 paneUp=viewMatrix[1].xyz;
            vec2 paneRay=vec2(dot(eyeDirection,paneRight),dot(eyeDirection,paneUp))/max(paneCos,.12);
            vec2 paneUv=vec2((panelU-12.0/64.0)/(40.0/64.0),
              (atlasY-162.0/512.0)/(36.0/512.0));
            vec2 linerUv=paneUv-paneRay*vec2(0.072,0.114);
            vec2 equipmentUv=paneUv-paneRay*vec2(0.19,0.25);
            float insideEdge=min(min(linerUv.x,1.0-linerUv.x),min(linerUv.y,1.0-linerUv.y));
            float frameShadow=1.0-smoothstep(0.018,0.13,insideEdge);
            float wallLight=smoothstep(0.06,0.92,paneUv.y)*(0.55+0.45*smoothstep(0.08,0.84,paneUv.x));
            vec3 cabin=vec3(0.030,0.044,0.046)+vec3(0.026,0.032,0.030)*wallLight;
            cabin+=outgoingLight*vec3(0.10,0.15,0.16);
            float paneVariant=panelColumn;
            float equipmentShift=(paneVariant-1.0)*0.13;
            vec2 equipmentCenter=vec2(0.62+equipmentShift,0.60+(1.0-paneVariant)*0.035);
            vec2 equipmentPoint=equipmentUv-equipmentCenter;
            vec2 equipmentBox=abs(equipmentPoint)-vec2(0.17,0.12);
            float equipmentSdf=length(max(equipmentBox,vec2(0.0)))+min(max(equipmentBox.x,equipmentBox.y),0.0);
            float equipmentMask=1.0-smoothstep(-0.009,0.014,equipmentSdf);
            float equipmentRim=(1.0-smoothstep(0.012,0.043,abs(equipmentSdf)))*equipmentMask;
            vec3 equipment=vec3(0.034,0.048,0.051)+vec3(0.018,0.023,0.023)*
              clamp(0.55-0.48*equipmentPoint.y+0.22*equipmentPoint.x,0.0,1.0);
            equipment=mix(equipment,vec3(0.014,0.022,0.025),equipmentRim*0.56);
            if(paneVariant<.5){
              vec2 accessPoint=equipmentPoint*vec2(13.7,12.8);
              float inset=1.-smoothstep(.56,1.,dot(accessPoint,accessPoint));
              equipment=mix(equipment,vec3(.012,.020,.023),inset*.70);
            }
            cabin=mix(cabin,equipment,equipmentMask*(1.-step(1.5,paneVariant))*.86);
            vec2 practicalCenter=vec2(0.19+0.21*paneVariant,0.26+0.08*mod(paneVariant,2.0));
            vec2 practicalPoint=equipmentUv-practicalCenter;
            float practicalBody=1.0-smoothstep(0.0001,0.00044,dot(practicalPoint,practicalPoint));
            float practicalSpill=1.0-smoothstep(0.025,0.16,length(practicalPoint));
            cabin+=vec3(0.062,0.038,0.021)*practicalBody+
              vec3(0.020,0.012,0.006)*practicalSpill;
            vec3 transmitted=cabin*vec3(0.78,0.88,0.91)*(1.0-0.46*frameShadow);
            transmitted=mix(transmitted,outgoingLight*vec3(0.25,0.36,0.39),frameShadow*0.56);
            vec3 reflected=siteLight*vec3(1.08,1.05,1.02);
            vec3 opticalSurface=mix(transmitted,reflected,glassFresnel);
            outgoingLight=mix(outgoingLight,opticalSurface,
              clamp(hullGlass*siteAltitudeFade,0.0,1.0));
          }
          if(metalReflectionWeight>0.002){
            vec3 copperReflection=siteLight*vec3(0.93,0.70,0.55);
            outgoingLight=mix(outgoingLight,copperReflection,
              clamp(metalReflectionWeight,0.0,0.58));
          }
        }
        #include <opaque_fragment>
      `);
    };

    // These fixed collars use one material. Bake their local transforms
    // once and keep both gaps clear of the open transfer hatch.
    const collars=[];
    for(const [y,radius] of [[1.14,2.02],[2.69,1.84],[3.97,1.68],[5.28,1.52],[4.18,1.67]]){
      const arc=y<lintel?2*Math.PI-2*portAngle:2*Math.PI;
      const ring=y===4.18?new T.TorusGeometry(radius,.035,7,32)
        :new T.TorusGeometry(radius,.047,6,y<lintel?42:48,arc);
      // The 48 angular divisions coincide with the taper. Drop only
      // strips whose vertices all sit inside the skin. At 2.69 m the
      // upper inner strip projects 2.9 mm beyond it, so keep that one.
      if(y!==4.18){
        const row=6*(y<lintel?42:48),source=ring.index.array;
        const end=(y===2.69?3:4)*row;
        source.copyWithin(2*row,end);
        ring.setIndex(new T.BufferAttribute(source.subarray(0,source.length-end+2*row),1));
      }
      if(y<lintel)ring.rotateZ(Math.PI/2+portAngle);
      collars.push(ring.rotateX(Math.PI/2).translate(0,y,0));
    }
    const collarCounts=collars.map(g=>g.index.count);
    const collarMesh=mesh(ship,joinIndexed(collars),palette.ship);
    collars.length=0;

    // Keep the mast separate so low camera views can cull the whole
    // antenna. The vertical supports and tanks share a second draw.
    // Keep a separate index range for each piece so the shadow raster can
    // project each shape without joining edges between unrelated parts.
    const rigPositions = [], rigColours = [], rigIndices = [], rigShadowRanges = [];
    const rigMaterial=material(new T.MeshStandardMaterial({vertexColors:true,metalness:.46,roughness:.52}));
    function emitRig(name){
      const assembly=new T.BufferGeometry();
      assembly.setAttribute('position',new T.Float32BufferAttribute(rigPositions,3));
      assembly.setAttribute('color',new T.BufferAttribute(new Uint8Array(rigColours),3,true));
      assembly.setIndex(rigIndices);
      assembly.computeVertexNormals();
      const part=mesh(ship,assembly,rigMaterial);
      part.name=name;
      part.userData.rigShadowRanges=rigShadowRanges.splice(0);
      rigPositions.length=rigColours.length=rigIndices.length=0;
    }
    function rigMatrix(x,y,z,rx=0,ry=0,rz=0,sx=1,sy=1,sz=1){
      return new T.Matrix4().compose(new T.Vector3(x,y,z),
        new T.Quaternion().setFromEuler(new T.Euler(rx,ry,rz)),new T.Vector3(sx,sy,sz));
    }
    const rigPoint=new T.Vector3(),rigTint=new T.Color();
    function rigBake(name,shape,matrix,baseHex,colourAt,disposeShape=false){
      const position=shape.attributes.position,offset=rigPositions.length/3,indexStart=rigIndices.length;
      rigTint.setHex(baseHex);
      for(let i=0;i<position.count;i++){
        rigPoint.fromBufferAttribute(position,i);
        if(colourAt)rigTint.setHex(colourAt(rigPoint));
        rigPoint.applyMatrix4(matrix);
        rigPositions.push(rigPoint.x,rigPoint.y,rigPoint.z);
        rigColours.push(Math.round(255*rigTint.r),Math.round(255*rigTint.g),Math.round(255*rigTint.b));
      }
      for(let i=0;i<shape.index.count;i++)rigIndices.push(offset+shape.index.getX(i));
      rigShadowRanges.push({name,start:indexStart,end:rigIndices.length});
      if(disposeShape)shape.dispose();
    }
    function rigBetween(name,a,b,radius,segments,hex){
      const start=new T.Vector3(...a),end=new T.Vector3(...b),direction=end.clone().sub(start);
      const length=direction.length(),rotation=new T.Quaternion().setFromUnitVectors(new T.Vector3(0,1,0),direction.normalize());
      const matrix=new T.Matrix4().compose(start.add(end).multiplyScalar(.5),rotation,new T.Vector3(1,1,1));
      rigBake(name,new T.CylinderGeometry(radius,radius,length,segments,1),matrix,hex,null,true);
    }

    const rigRibBottom=1.72,rigRibTop=4.62;
    const rigShellRadiusAt=y=>2.05-(y-.775)*(.55/4.55);
    const rigRibGeometry=new T.BufferGeometry();
    const rigRibVertices=[];
    for(const [y,radius] of [[rigRibBottom,rigShellRadiusAt(rigRibBottom)],[rigRibTop,rigShellRadiusAt(rigRibTop)]]){
      rigRibVertices.push(radius-.015,y,-.085,radius+.135,y,-.085,
        radius+.135,y,.085,radius-.015,y,.085);
    }
    rigRibGeometry.setAttribute('position',new T.Float32BufferAttribute(rigRibVertices,3));
    rigRibGeometry.setIndex([0,1,2,0,2,3,4,6,5,4,7,6,1,6,2,1,5,6,0,3,7,0,7,4,3,2,6,3,6,7,0,5,1,0,4,5]);
    rigRibGeometry.computeVertexNormals();
    const rigRibColour=point=>{
      const inner=rigShellRadiusAt(point.y)-.015;
      const across=(point.x-inner)/.15;
      if(across<.18)return 0x777971;
      return point.y<2.1?0xac9f8a:0xd4cec0;
    };
    for(let i=0;i<8;i++){
      if(i===2)continue;
      const angle=i/8*Math.PI*2;
      const rotation=rigMatrix(0,0,0,0,-angle,0);
      rigBake('rib',rigRibGeometry,rotation,0xc6c0b4,rigRibColour);
    }
    rigRibGeometry.dispose();

    // A narrow rolled shoulder transitions to the brushed tank body.
    const rigTankGeometry=new T.CylinderGeometry(.15,.18,1.34,7,2);
    const tankWall=rigTankGeometry.attributes.position;
    for(let i=8;i<16;i++){
      const r=.15+.03*(.06/1.34);
      tankWall.setXYZ(i,tankWall.getX(i)*r/.165,.61,tankWall.getZ(i)*r/.165);
    }
    const rigTankColour=p=>p.y>.65?0xb7ab93:p.y>0?0x545e5c:0x333b3c;
    for(let i=0;i<8;i++){
      if(i===2)continue;
      const angle=i/8*Math.PI*2;
      const x=Math.cos(angle)*1.99,z=Math.sin(angle)*1.99;
      rigBake('tank',rigTankGeometry,
        rigMatrix(x,1.85,z,-Math.sin(angle)*.12,0,Math.cos(angle)*.12),0x354145,rigTankColour);
    }
    rigTankGeometry.dispose();
    emitRig('supports');

    // The mast keeps its earlier centre, width and height. The collar and
    // braces join it to the dish mount.
    rigBake('mast',cylGeo,rigMatrix(-.8,6.4,0,0,0,0,.105,1.32,.105),0x455052,
      point=>Math.abs(point.y)>.43?0x303a3c:0x59615d);
    rigBake('mast-collar',new T.CylinderGeometry(.12,.12,.07,8,1),rigMatrix(-.8,7.005,0),0x58615c,null,true);

    // This shallow metal dish uses the old spherical cap's rim radius and
    // axial limits. Its faces point into the bowl, toward the feed unit.
    const rigDishRadius=.336,rigDishRings=3,rigDishSegments=16;
    const rigDishBottom=.46*Math.cos(.82),rigDishRim=.46,rigDishDepth=rigDishRim-rigDishBottom;
    const rigDishGeometry=new T.BufferGeometry(),rigDishVertices=[[0,rigDishBottom,0]],rigDishIndices=[];
    for(let ring=1;ring<=rigDishRings;ring++){
      const radius=rigDishRadius*ring/rigDishRings;
      const y=rigDishBottom+rigDishDepth*(radius/rigDishRadius)**2;
      for(let j=0;j<rigDishSegments;j++){
        const angle=j/rigDishSegments*Math.PI*2;
        rigDishVertices.push([radius*Math.cos(angle),y,radius*Math.sin(angle)]);
      }
    }
    for(let j=0;j<rigDishSegments;j++)rigDishIndices.push(0,1+(j+1)%rigDishSegments,1+j);
    for(let ring=0;ring<rigDishRings-1;ring++){
      const inner=1+ring*rigDishSegments,outer=inner+rigDishSegments;
      for(let j=0;j<rigDishSegments;j++){
        const next=(j+1)%rigDishSegments,a=inner+j,b=inner+next,c=outer+next,d=outer+j;
        rigDishIndices.push(a,b,d,b,c,d);
      }
    }
    rigDishGeometry.setAttribute('position',new T.Float32BufferAttribute(rigDishVertices.flat(),3));
    rigDishGeometry.setIndex(rigDishIndices);
    const rigDishFrame=rigMatrix(-.84,6.73,0,0,0,1.17);
    const rigDishColour=point=>{
      const radius=Math.hypot(point.x,point.z),phase=Math.cos(Math.atan2(point.z,point.x)*4);
      if(radius>.30)return 0xd5cebd;
      if(radius<.075)return 0x8d9691;
      return Math.abs(phase)>.94?0xc5c7bf:0xb1bbb9;
    };
    rigBake('dish',rigDishGeometry,rigDishFrame,0xb6bdb7,rigDishColour);
    // Back the reflector with a separately shaded reverse winding. Keep
    // the rest of the fixed assembly in the normal single-sided path.
    rigDishGeometry.index.array.reverse();
    rigBake('dish-back',rigDishGeometry,rigDishFrame,0x59625f,null,true);

    // The lip, feed supports and compact receiver are parts of the same mesh.
    const rigDishPoint=point=>new T.Vector3(...point).applyMatrix4(rigDishFrame).toArray();
    const rigFlangePose=rigDishFrame.clone().multiply(rigMatrix(0,rigDishRim,0,Math.PI/2));
    rigBake('dish-flange',new T.TorusGeometry(.321,.015,3,16),rigFlangePose,0xc3bca9,null,true);
    const rigFeedPoint=rigDishPoint([0,.49,0]);
    for(let i=0;i<3;i++){
      const angle=i/3*Math.PI*2;
      rigBetween('feed-support',rigDishPoint([.32*Math.cos(angle),rigDishRim-.012,.32*Math.sin(angle)]),
        rigFeedPoint,.012,6,0x858f8c);
    }
    rigBake('feed-body',new T.CylinderGeometry(.036,.044,.06,8,1),
      rigDishFrame.clone().multiply(rigMatrix(0,.49,0)),0x384448,null,true);
    rigBake('feed-head',new T.SphereGeometry(.04,8,5),
      rigDishFrame.clone().multiply(rigMatrix(0,.535,0)),0xc6aa76,null,true);
    rigBake('feed-cap',new T.CylinderGeometry(.018,.018,.025,6,1),
      rigDishFrame.clone().multiply(rigMatrix(0,.565,0)),0x53676a,null,true);
    const rigMountPose=rigDishFrame.clone().multiply(rigMatrix(0,.29,0));
    rigBake('dish-mount',new T.CylinderGeometry(.095,.075,.104,8,1),rigMountPose,0x56605c,null,true);
    for(const target of [rigDishPoint([-.08,.255,0]),rigDishPoint([.08,.255,0])])
      rigBetween('mount-brace',[-.8,7.0,0],target,.014,5,0x5b625d);

    emitRig('antenna');

    // The missing sector of the cylindrical hull leaves a 64 by 226
    // texel strip behind the opening. Use its centre for the eight dome
    // gores. Fold the U coordinates back at each join so the cap keeps
    // the original shared vertices. Keep a gutter around the print.
    const panelWash=plate.createLinearGradient(5,0,59,0);
    [
      ['#686a60',0],['#a4a495',.035],['#d6d3c5',.16],
      ['#e9e6d9',.48],['#d9d5c7',.82],['#a0a193',.968],['#686a61',1]
    ].forEach(([c,p])=>panelWash.addColorStop(p,c));
    plate.fillStyle=panelWash;
    plate.fillRect(4,264,56,206);
    const capDust=plate.createLinearGradient(6,414,58,464);
    capDust.addColorStop(0,'rgba(142,117,82,0)');
    capDust.addColorStop(.68,'rgba(172,138,97,.065)');
    capDust.addColorStop(1,'rgba(194,155,109,.16)');
    plate.fillStyle=capDust; plate.fillRect(5,414,54,50);
    // Fine gore joints follow the cap toward its lower rim.
    for(let i=0;i<7;i++){
      const edgeX=8+i*8, lowerX=32+(edgeX-32)*.46;
      plate.strokeStyle='rgba(58,65,59,.26)'; plate.lineWidth=.58;
      plate.beginPath(); plate.moveTo(edgeX,294); plate.lineTo(lowerX,423); plate.stroke();
      plate.strokeStyle='rgba(248,242,224,.40)'; plate.lineWidth=.42;
      plate.beginPath(); plate.moveTo(edgeX+.75,294); plate.lineTo(lowerX+.5,423); plate.stroke();
    }
    for(let i=0;i<18;i++){
      const sx=7+wear()*50, sy=310+wear()*132;
      if(sy>389 && sy<414 && sx>19 && sx<44) continue;
      plate.strokeStyle=wear()<.62?'rgba(248,239,216,.43)':'rgba(91,77,55,.32)';
      plate.lineWidth=.42+wear()*.32;
      plate.beginPath(); plate.moveTo(sx,sy); plate.lineTo(sx+1.2+wear()*3.1,sy+(wear()-.5)*1.1); plate.stroke();
    }
    function capStrip(y,h,c){
      plate.fillStyle=c;plate.fillRect(4,y,56,h);
    }
    capStrip(264,19,'#555d59');
    capStrip(283,4,'#817565');
    capStrip(287,2,'#424947');
    capStrip(289,2,'#f0ead9');
    for(const y of [304,386,424,454]){
      capStrip(y-1,1,'#e6e0d1');
      capStrip(y,1.5,'#74786e');
      capStrip(y+1.5,1,'#c1bdad');
      capStrip(y+2.5,.55,'rgba(43,49,44,.26)');
    }
    capStrip(425,12,'#9b9e92');
    capStrip(427,2,'#515852');
    capStrip(433,3,'#73786f');
    capStrip(455,15,'#515854');
    for(let y=311;y<=451;y+=10){
      for(const x of [9,54]){
        plate.fillStyle='#51584f';plate.fillRect(x,y,1.6,2.4);
        plate.fillStyle='#e8e3d2';plate.fillRect(x,y,1.3,1);
      }
    }
    // A flush equipment hatch sits above the lower ring with a real gasket shadow.
    plate.fillStyle='rgba(39,45,41,.48)';plate.fillRect(20,391,24,23);
    plate.fillStyle='#646a61';plate.fillRect(20,390,24,23);
    plate.fillStyle='#d3d1c4';plate.fillRect(21,391,22,21);
    plate.fillStyle='#e5e2d5';plate.fillRect(22,392,20,19);
    plate.fillStyle='rgba(42,48,43,.34)';plate.fillRect(22,410,20,1.2);
    plate.fillStyle='#646a61';
    for(let i=0;i<5;i++)plate.fillRect(25,395+3*i,14,1.5);
    plate.fillStyle='#8b9187';plate.fillRect(39,397,2,5);
    // The red channel already contains Curiosity soil contrast plus the
    // site's simulated ripples. Stamp a thin dust film into this canvas
    // once. Keep pressure glass clear and collect more grains at the skirt.
    {
      const stamp=document.createElement('canvas');
      stamp.width=256; stamp.height=128;
      const ctx=stamp.getContext('2d'),specks=ctx.createImageData(256,128);
      const grains=groundMap.image.data,ink=specks.data;
      for(let i=0;i<ink.length;i+=4){
        const d=grains[i+Math.floor(i/1024)*1024]-127;
        ink[i]=d>0?243:75;ink[i+1]=d>0?217:47;ink[i+2]=d>0?181:28;
        ink[i+3]=Math.abs(d)*.48;
      }
      ctx.putImageData(specks,0,0);
      plate.save();
      plate.fillStyle=plate.createPattern(stamp,'repeat');
      plate.globalAlpha=.56;
      plate.fillRect(0,0,1024,154);
      plate.fillRect(0,210,1024,204);
      plate.globalAlpha=.95;
      plate.fillRect(0,414,1024,98);
      plate.restore();
    }
    const capGeometry=geometry(new T.SphereGeometry(1.5,48,20,0,Math.PI*2,0,Math.PI/2));
    const capUV=capGeometry.attributes.uv;
    for(let i=0;i<capUV.count;i++){
      const column=(i%49)%12, along=Math.floor(i/49)/20;
      const across=1-Math.abs(column/6-1);
      capUV.setXY(i,(5+54*across)/1024,1-(270+193*along)/512);
    }
    const topCap=mesh(ship,capGeometry,shipBody.material,0,5.32,0);
    topCap.scale.y=.78;
    mesh(ship, geometry(new T.CylinderGeometry(1.94, 1.92, 0.34, 14)), palette.shipDark, 0, 0.865, 0);
    const belt = mesh(ship, geometry(new T.TorusGeometry(1.92,.055,7,28,2*Math.PI-2*portAngle).rotateZ(Math.PI/2+portAngle)), palette.copper, 0, 2.15, 0);
    belt.rotation.x = Math.PI / 2;
    // A dark, recessed transfer tunnel keeps the full doorway height clear.
    addBox(ship, palette.shipDark, 0, 3.73, 1.72, 1.28, 1.0, 0.16);
    const hatchGlass=addBox(ship,material(palette.glass.clone()),0,3.76,1.82,.99,.72,.06);
    hatchGlass.material.color.setHex(0x20343c);
    hatchGlass.material.metalness=0.045;
    hatchGlass.material.roughness=0.14;
    hatchGlass.material.emissive.setHex(0x06131a);
    hatchGlass.material.emissiveIntensity=0.22;
    // Use the visor's filtered site panorama. Sample the environment
    // along the moving eye ray. Keep a dark pressure seal and lower sill.
    hatchGlass.material.onBeforeCompile=shader=>{
      shader.uniforms.sitePanorama={value:visorEnvironment};
      shader.uniforms.landerOrigin={value:ship.position};
      shader.vertexShader='varying vec2 vPane;\n'+shader.vertexShader.replace(
        '#include <begin_vertex>', '#include <begin_vertex>\n vPane=uv;');
      shader.fragmentShader='uniform sampler2D sitePanorama; uniform vec3 landerOrigin; varying vec2 vPane;\n'+shader.fragmentShader.replace(
        '#include <opaque_fragment>',`
          vec3 toEye=normalize(vViewPosition);
          vec2 rim=abs(vPane-.5)*vec2(.99,.72)-vec2(.40,.27);
          float edge=length(max(rim,vec2(0.)))+min(0.,max(rim.x,rim.y));
          float width=clamp(fwidth(edge),.002,.024);
          float pane=1.-smoothstep(.05-width,.05+width,edge);
          float bead=1.-smoothstep(.002,.005+width,abs(edge-.062));
          // The inset pane faces up about ten degrees. Its bow increases near the seal.
          vec2 bow=(vPane-.5)*(.215+.23*smoothstep(.024,.055,edge));
          vec3 worldUpView=mat3(viewMatrix)*vec3(0.,1.,0.);
          vec3 paneNormal=normalize(normal+worldUpView*.174+
            mat3(viewMatrix)*vec3(0.,bow.y,-bow.x));
          vec3 bounced=(vec4(reflect(-toEye,paneNormal),0.)*viewMatrix).xyz;
          vec2 env=vec2(atan(bounced.z,bounced.x),asin(clamp(bounced.y,-1.,1.)))*vec2(.15915494,.31830989)+.5;
          float localFade=1.-smoothstep(12.,120.,landerOrigin.y);
          vec3 siteReflection=vec3(0.0);
          if(localFade>0.002)siteReflection=textureLod(sitePanorama,env,.05).rgb;
          float viewCos=clamp(dot(toEye,paneNormal),0.,1.);
          // The coated laminate adds several weak surface reflections.
          float fresnel=.195+.805*pow(1.-viewCos,5.);
          float gasket=1.-smoothstep(.003,.011+width,abs(edge-.053));
          vec3 frame=outgoingLight*(.35-.24*gasket)+vec3(.22,.195,.145)*bead;
          vec3 paneRight=normalize(mat3(viewMatrix)*vec3(0.,0.,-1.));
          vec3 paneUp=normalize(worldUpView);
          float paneCos=max(viewCos,.12);
          vec2 projectedEye=vec2(dot(toEye,paneRight),dot(toEye,paneUp))/paneCos;
          vec2 linerUv=clamp(vPane-projectedEye*vec2(.018,.025),vec2(0.),vec2(1.));
          vec2 linerRim=abs(linerUv-.5)*vec2(.99,.72)-vec2(.378,.245);
          float linerEdge=length(max(linerRim,vec2(0.)))+min(0.,max(linerRim.x,linerRim.y));
          float linerMask=1.-smoothstep(.012-width,.012+width,linerEdge);
          float innerRim=1.-smoothstep(0.,.07,max(0.,.05-edge));
          vec2 equipmentUv=clamp(vPane-projectedEye*vec2(.052,.082),vec2(0.),vec2(1.));
          float innerDepth=min(min(linerUv.x,1.-linerUv.x),min(linerUv.y,1.-linerUv.y));
          float recessShadow=1.-smoothstep(.018,.15,innerDepth);
          float cabinWash=smoothstep(.10,.88,linerUv.y)*(.55+.45*smoothstep(.08,.9,linerUv.x));
          vec3 cavity=vec3(.022,.034,.040)+vec3(.025,.030,.031)*cabinWash;
          vec3 liner=vec3(.050,.067,.070)+outgoingLight*vec3(.11,.16,.18);
          vec2 equipmentCenter=vec2(.65,.63);
          vec2 equipmentPoint=equipmentUv-equipmentCenter;
          vec2 equipmentBox=abs(equipmentPoint)-vec2(.16,.115);
          float equipmentSdf=length(max(equipmentBox,vec2(0.)))+min(max(equipmentBox.x,equipmentBox.y),0.);
          float equipmentMask=1.-smoothstep(-.009,.015,equipmentSdf);
          float equipmentRim=(1.-smoothstep(.012,.042,abs(equipmentSdf)))*equipmentMask;
          vec3 equipment=vec3(.034,.048,.052)+vec3(.019,.023,.024)*
            clamp(.54-.48*equipmentPoint.y+.20*equipmentPoint.x,0.,1.);
          equipment=mix(equipment,vec3(.014,.022,.026),equipmentRim*.56);
          vec2 accessPoint=(equipmentUv-(equipmentCenter+vec2(.018,0.)))/vec2(.070,.075);
          float accessRadius=length(accessPoint);
          float accessMask=1.-smoothstep(.78,1.,accessRadius);
          float accessRing=(1.-smoothstep(.035,.105,abs(accessRadius-.68)))*accessMask;
          equipment=mix(equipment,vec3(.012,.020,.024),accessMask*.56);
          equipment+=vec3(.023,.029,.031)*accessRing*.30;
          float latchA=1.-smoothstep(.010,.020,length(equipmentUv-(equipmentCenter+vec2(-.13,-.078))));
          float latchB=1.-smoothstep(.010,.020,length(equipmentUv-(equipmentCenter+vec2(.13,.078))));
          equipment+=vec3(.019,.024,.025)*(latchA+latchB);
          vec3 transmitted=mix(cavity,liner,linerMask);
          transmitted=mix(transmitted,equipment,equipmentMask*linerMask*.84);
          vec2 practicalPoint=equipmentUv-vec2(.24,.31);
          float practicalBody=1.-smoothstep(.010,.021,length(practicalPoint*vec2(1.,1.35)));
          float practicalSpill=1.-smoothstep(.025,.16,length(practicalPoint));
          transmitted+=vec3(.060,.037,.020)*practicalBody+
            vec3(.019,.012,.006)*practicalSpill;
          transmitted*=vec3(.80,.89,.92)*(1.-.38*recessShadow);
          transmitted*=1.-.24*innerRim;
          vec3 reflected=siteReflection*vec3(1.06,1.03,.99)*localFade;
          vec3 paneSurface=mix(transmitted,reflected,fresnel);
          paneSurface*=mix(1.,.78,innerRim);
          outgoingLight=mix(frame,paneSurface,pane);
          #include <opaque_fragment>
        `);
    };
    addBox(ship, palette.copper, 0, 3.28, 1.79, 1.28, 0.08, 0.12);
    // A continuous recessed passage. Folds in the pressure seals,
    // floor strips and low-level lights share one indexed, unlit mesh.
    // Colours include the baked spill from the overhead fixture.
    const tunnel=geometry(new T.BufferGeometry());
    const tunnelVertices=[], tunnelColors=[], tunnelFaces=[];
    const tintHatch=new T.Color();
    // Bake the hatch's weak ceiling spill and the darker, deeper corners
    // into the existing vertex colours. This runs while the mesh is built.
    function hatchColor(colour,point){
      tintHatch.setHex(colour);
      const depth=smoothRamp((point[2]-.69)/1.39);
      const edge=Math.max(Math.abs(point[0])/.62,Math.abs(point[1]-2.045)/.99);
      const occlusion=1-.105*smoothRamp((edge-.66)/.36);
      const falloff=(.84+.16*depth)*occlusion;
      const ceiling=smoothRamp((point[1]-2.04)/.91)*(1-.35*depth);
      tunnelColors.push(tintHatch.r*falloff*(1+.035*ceiling),
        tintHatch.g*falloff*(1+.012*ceiling),
        tintHatch.b*falloff*(1-.035*ceiling));
    }
    function tunnelPanel(a,b,c,d,colour){
      const k=tunnelVertices.length/3;
      tunnelVertices.push(...a,...b,...c,...d);
      hatchColor(colour,a);hatchColor(colour,b);hatchColor(colour,c);hatchColor(colour,d);
      tunnelFaces.push(k,k+1,k+2,k,k+2,k+3);
    }
    // The visible threshold and the boot solver share the same rise.
    // Keep the two frame supports underneath the tread, including at
    // the outside edge of the hinge where the slope changes.
    function sillHeight(u){
      return 1.02+.032*smoothRamp((2.07-u)/.23);
    }
    let rimLast;
    function gasket(z,w,h,edge,wall,floor,ceiling){
      const l=z>.73&&w<.81?sillHeight(z)-.001:2.045-h,t=2.045+h;
      const current=[[-w+edge,l,z],[w-edge,l,z],[w,l+edge,z],[w,t-edge,z],
        [w-edge,t,z],[-w+edge,t,z],[-w,t-edge,z],[-w,l+edge,z]];
      if(rimLast)for(let j=0;j<8;j++){
        const k=(j+1)%8;
        tunnelPanel(rimLast[j],rimLast[k],current[k],current[j],
          j===0?floor:j===4?ceiling:j===2||j===6?wall:j<2||j===7?floor:ceiling);
      }
      rimLast=current;
    }
    gasket(1.43,.81,1.07,0,0,0,0);
    gasket(2.09,.81,1.07,0,0x27302f,0x283034,0x414342);
    gasket(2.07,.641,1.005,.084,0x393b37,0x56504a,0x645440);
    // Thin compression shoulders break up the broad rubber bands at the
    // hatch mouth and catch only a small amount of warm reflected light.
    gasket(2.055,.641,1.005,.084,0x282d2c,0x3a3832,0x484238);
    gasket(1.99,.628,1.005,.084,0x171b1c,0x342e27,0x3f362e);
    gasket(1.975,.626,1.002,.084,0x242827,0x39352f,0x464035);
    gasket(1.96,.60,.99,.09,0x665c50,0x74624e,0x8a7056);
    gasket(1.85,.60,.99,.09,0x403b36,0x4b443b,0x625342);
    gasket(1.80,.62,1,.09,0x1a1e1e,0x2e3434,0x363537);
    gasket(1.52,.62,1,.09,0x303437,0x41403a,0x4e483e);
    gasket(1.52,.59,.985,.09,0x161c20,0x1f2426,0x2e3132);
    gasket(1.48,.59,.985,.09,0x51493f,0x68563f,0x51493f);
    gasket(1.47,.62,1,.09,0x141b21,0x212025,0x1d1f1f);
    gasket(.73,.62,1,.09,0x161f24,0x282a2a,0x171c20);
    gasket(.73,.54,.91,.08,0x354042,0x384042,0x344144);
    gasket(.69,.54,.91,.08,0x151a1c,0x151a1c,0x151a1c);
    // The rear bulkhead is a sealed pressure door. Its stepped, octagonal
    // rings sit within the existing passage and use baked colours for the
    // warm ceiling spill, gasket shadow, and worn metal edges.
    tunnelPanel([-.55,1.13,.685],[.55,1.13,.685],[.55,2.96,.685],[-.55,2.96,.685],0x151c20);
    for(const side of [-1,1]){
      const x=.614*side;
      for(const y of [1.31,2.58]){
        tunnelPanel([x,y,1.29],[x,y,1.04],[x,y+.05,1.04],[x,y+.05,1.29],0x90bbba);
      }
      for(let j=0;j<4;j++){
        const z=.86+.24*j;
        tunnelPanel([.33*side,1.052,z],[.40*side,1.052,z],[.40*side,1.052,z+.12],[.33*side,1.052,z+.12],0xc7a65e);
      }
    }
    // Small, flush mounting pads and service plates sit on the copper
    // outer frame. Their muted finish keeps the silhouette unchanged.
    for(const side of [-1,1])for(const y of [1.13,2.99]){
      const x=side*.77,z=2.186;
      tunnelPanel([x-.024,y-.031,z],[x+.024,y-.031,z],
        [x+.024,y+.031,z],[x-.024,y+.031,z],0x684c3d);
      const boltZ=2.188;
      tunnelPanel([x-.006,y-.006,boltZ],[x+.006,y-.006,boltZ],
        [x+.006,y+.006,boltZ],[x-.006,y+.006,boltZ],0x9b7958);
    }
    tunnelPanel([-.125,3.145,2.186],[.125,3.145,2.186],
      [.125,3.175,2.186],[-.125,3.175,2.186],0x765342);
    for(const x of [-.145,.145]){
      tunnelPanel([x-.005,3.155,2.188],[x+.005,3.155,2.188],
        [x+.005,3.165,2.188],[x-.005,3.165,2.188],0xa07b59);
    }
    const passageCount=tunnelFaces.length;
    function pressureQuad(a,b,c,d,colours){
      const k=tunnelVertices.length/3;
      tunnelVertices.push(...a,...b,...c,...d);
      hatchColor(colours[0],a);hatchColor(colours[1],b);
      hatchColor(colours[2],c);hatchColor(colours[3],d);
      tunnelFaces.push(k,k+1,k+2,k,k+2,k+3);
    }
    function pressureTri(a,b,c,colour){
      const k=tunnelVertices.length/3;
      tunnelVertices.push(...a,...b,...c);
      hatchColor(colour,a);hatchColor(colour,b);hatchColor(colour,c);
      tunnelFaces.push(k,k+1,k+2);
    }
    function pressureOct(w,h,cut,z,cx=0,cy=2.045){
      return [[cx-w+cut,cy-h,z],[cx+w-cut,cy-h,z],[cx+w,cy-h+cut,z],
        [cx+w,cy+h-cut,z],[cx+w-cut,cy+h,z],[cx-w+cut,cy+h,z],
        [cx-w,cy+h-cut,z],[cx-w,cy-h+cut,z]];
    }
    function pressureRing(outer,inner,colours){
      for(let j=0;j<8;j++){
        const k=(j+1)%8;
        tunnelPanel(outer[j],outer[k],inner[k],inner[j],colours[j]);
      }
    }
    function pressureFill(loop,colours,cx=0,cy=2.045,z=0.712){
      const centre=[cx,cy,z];
      for(let j=0;j<8;j++)pressureTri(centre,loop[j],loop[(j+1)%8],colours[j]);
    }
    function pressureRect(x0,y0,x1,y1,z){
      return [[x0,y0,z],[x1,y0,z],[x1,y1,z],[x0,y1,z]];
    }
    function pressureRectRing(outer,inner,colours){
      for(let j=0;j<4;j++){
        const k=(j+1)%4;
        tunnelPanel(outer[j],outer[k],inner[k],inner[j],colours[j]);
      }
    }
    pressureRing(pressureOct(.548,.91,.075,.687),pressureOct(.531,.893,.075,.693),
      [0x252c2c,0x303330,0x263035,0x293033,0x67553e,0x806747,0x423b31,0x252b2d]);
    pressureRing(pressureOct(.531,.893,.075,.693),pressureOct(.505,.867,.075,.694),
      [0x0b1115,0x101619,0x080d10,0x111719,0x24221d,0x30271d,0x111519,0x0b1115]);
    pressureRing(pressureOct(.505,.867,.075,.694),pressureOct(.474,.836,.075,.710),
      [0x30383a,0x46504e,0x303b3d,0x48504b,0x92714b,0xa17a4c,0x4f493f,0x333b3d]);
    pressureFill(pressureOct(.474,.836,.075,.712),
      [0x3b4446,0x424a4a,0x4b5150,0x53544f,0x8b704d,0x987852,0x4b4c49,0x404749]);
    pressureRing(pressureOct(.461,.821,.075,.713),pressureOct(.442,.802,.075,.718),
      [0x252d30,0x353b3a,0x293033,0x393d39,0x806547,0x8a6b48,0x363638,0x272e31]);
    for(const side of [-1,1]){
      const outer=side<0?pressureRect(-.405,1.345,-.012,2.745,.716):pressureRect(.012,1.345,.405,2.745,.716);
      const inner=side<0?pressureRect(-.382,1.368,-.012,2.722,.724):pressureRect(.012,1.368,.382,2.722,.724);
      pressureRectRing(outer,inner,side<0?
        [0x252c30,0x454947,0x92724e,0x46433b]:[0x454947,0x252c30,0x46433b,0x92724e]);
      pressureQuad(inner[0],inner[1],[inner[1][0],2.045,.724],[inner[0][0],2.045,.724],
        side<0?[0x303b40,0x394245,0x5b5a50,0x5d594e]:[0x394245,0x303b40,0x5d594e,0x5b5a50]);
      pressureQuad([inner[0][0],2.045,.724],[inner[1][0],2.045,.724],inner[2],inner[3],
        side<0?[0x474b49,0x4c4d49,0x8b704d,0x997850]:[0x4c4d49,0x474b49,0x997850,0x8b704d]);
      tunnelPanel([side*.055,1.47,.729],[side*.33,1.47,.729],
        [side*.33,1.49,.729],[side*.055,1.49,.729],0x687064);
      tunnelPanel([side*.055,2.60,.729],[side*.33,2.60,.729],
        [side*.33,2.62,.729],[side*.055,2.62,.729],0x776a52);
      tunnelPanel([side*.39,1.48,.730],[side*.375,1.50,.730],
        [side*.375,1.56,.730],[side*.39,1.54,.730],0x9b8057);
      tunnelPanel([side*.39,2.54,.730],[side*.375,2.56,.730],
        [side*.375,2.62,.730],[side*.39,2.60,.730],0x655b49);
    }
    tunnelPanel([-.008,1.37,.730],[.008,1.37,.730],[.008,2.72,.730],[-.008,2.72,.730],0x111a1f);
    tunnelPanel([-.30,2.026,.732],[-.072,2.026,.732],[-.072,2.064,.732],[-.30,2.064,.732],0x8c7859);
    tunnelPanel([.072,2.026,.732],[.30,2.026,.732],[.30,2.064,.732],[.072,2.064,.732],0x817354);
    const lockOuter=pressureRect(-.15,1.89,.15,2.20,.731);
    const lockInner=pressureRect(-.126,1.914,.126,2.176,.733);
    pressureRectRing(lockOuter,lockInner,[0x242c30,0x3d4545,0x8b704d,0x554a39]);
    pressureQuad(lockInner[0],lockInner[1],lockInner[2],lockInner[3],
      [0x343d40,0x3b4445,0x6f5d43,0x786247]);
    pressureRing(pressureOct(.071,.071,.028,.734,0,2.045),pressureOct(.047,.047,.018,.738,0,2.045),
      [0x9b8055,0x735f43,0x6f624a,0x927650,0xad8d5a,0x806a4c,0x675b48,0x8d764f]);
    pressureFill(pressureOct(.047,.047,.018,.739,0,2.045),
      [0x516068,0x70706a,0x6b716f,0x8b8069,0x9a835b,0x82775e,0x536064,0x4b575b],0,2.045,.739);
    for(const side of [-1,1]){
      pressureFill(pressureOct(.027,.027,.010,.737,side*.352,2.045),
        [0x78694c,0x887653,0x6b6353,0x8b7952,0x998457,0x6c624e,0x655d50,0x80704f],side*.352,2.045,.737);
    }
    for(const side of [-1,1])for(const y of [1.962,2.128]){
      tunnelPanel([side*.105,y,.739],[side*.118,y,.739],[side*.118,y+.013,.739],[side*.105,y+.013,.739],0xa2875c);
    }
    tunnelPanel([-.022,2.151,.739],[.022,2.151,.739],[.022,2.165,.739],[-.022,2.165,.739],0xb58b53);
    for(const side of [-1,1])for(const y of [1.43,2.66]){
      tunnelPanel([side*.365,y,.731],[side*.382,y,.731],[side*.382,y+.018,.731],[side*.365,y+.018,.731],0xb18b5a);
    }
    tunnelPanel([-.29,1.57,.731],[-.22,1.58,.731],[-.26,1.60,.731],[-.32,1.59,.731],0x697170);
    tunnelPanel([.21,1.74,.731],[.29,1.73,.731],[.27,1.75,.731],[.20,1.76,.731],0x565e5d);
    tunnelPanel([-.28,2.48,.731],[-.20,2.49,.731],[-.23,2.51,.731],[-.30,2.50,.731],0x767060);
    tunnelPanel([.22,2.33,.731],[.30,2.32,.731],[.28,2.34,.731],[.21,2.35,.731],0x636766);
    tunnel.setAttribute('position',new T.Float32BufferAttribute(tunnelVertices,3));
    tunnel.setAttribute('color',new T.Float32BufferAttribute(tunnelColors,3));
    tunnel.setIndex(tunnelFaces);
    const passage=mesh(ship,tunnel,material(new T.MeshBasicMaterial({vertexColors:true,side:T.DoubleSide})));
    // Only submit the inner door detail when the eye can see through
    // the hatch. The ship faces world +X. Extend the view cone from the
    // opposite edges of the lock plate and clear opening, with margin.
    const doorCount=tunnel.index.count;
    passage.onBeforeRender=(_renderer,_scene,eye)=>{
      const e=eye.matrixWorld.elements;
      const depth=e[12]-ship.position.x;
      const beyond=depth-2.09;
      const hidden=depth<.60 || (beyond>0 && (
        Math.abs(e[14]-ship.position.z)>.66+.92*beyond ||
        Math.abs(e[13]-ship.position.y-2.045)>1.03+1.48*beyond
      ));
      tunnel.drawRange.count=hidden?passageCount:doorCount;
    };
    addBox(ship, palette.ship, -0.69, 2.06, 1.99, 0.10, 2.08, 0.22);
    addBox(ship, palette.ship, 0.69, 2.06, 1.99, 0.10, 2.08, 0.22);
    addBox(ship, palette.ship, 0, 3.10, 1.99, 1.38, 0.10, 0.22);
    addBox(ship, palette.ship, 0, 0.966, 1.975, 1.38, 0.10, 0.19);
    addBox(ship, palette.copper, -0.77, 2.06, 2.12, 0.10, 2.20, 0.13);
    addBox(ship, palette.copper, 0.77, 2.06, 2.12, 0.10, 2.20, 0.13);
    addBox(ship, palette.copper, 0, 3.16, 2.12, 1.64, 0.10, 0.13);
    addBox(ship, palette.shipDark, 0, 0.90, 2.10, 1.48, 0.08, 0.24);
    const hatchLamp = addBox(ship, palette.cyan, 0, 3.22, 2.20, 0.22, 0.08, 0.06);
    hatchLamp.material.emissiveIntensity = 1.2;
    // The bottom hinge places the extended deck from (z 2.07, y 1.02) to
    // (z 4.15, y 0.04). The folded deck rests over the doorway on the hull.
    const rampLength = Math.hypot(2.08, 0.98);
    const rampOpenAngle = Math.atan2(0.98, 2.08);
    const rampPivot = group(ship, 0, 1.02, 2.07);
    // Use the soil texture as embedded grit on a dark anodised deck.
    // The two under-deck runners still share its instanced box draw.
    const decking = material(new T.MeshStandardMaterial({
      color:0x414447,metalness:.37,roughness:.76,map:groundMap
    }));
    decking.onBeforeCompile=shader=>{
      shader.fragmentShader=shader.fragmentShader.replace('#include <map_fragment>',`
        vec2 deckUV=vMapUv*(${regolithSpan}/${terrainSize}.);
        float abrasion=texture2D(map,deckUV*vec2(1.2,1.8)).r-.5;
        float rim=abs(deckUV.x-.5);
        float groove=abs(fract((deckUV.y-.035)*10.75+.5)-.5);
        float shadow=1.-smoothstep(.16,.29,groove);
        float dust=smoothstep(.33,.47,rim+.055*abrasion);
        float lane=1.-smoothstep(.042,.09,abs(rim-.168));
        diffuseColor.rgb*=1.+.75*abrasion-.42*shadow+.21*lane;
        diffuseColor.rgb+=vec3(.059,.027,.012)*dust;
        diffuseColor.rgb*=1.-.55*smoothstep(.476,.49,rim);
      `);
    };
    const rampDeck = mesh(rampPivot, boxGeo, decking);
    rampDeck.position.set(0, -0.079, rampLength * 0.5);
    rampDeck.scale.set(1.52, 0.14, rampLength);
    for (const side of [-1, 1]) {
      const runner = mesh(rampPivot, boxGeo, decking);
      runner.position.set(side * 0.59, -0.175, rampLength * 0.5);
      runner.scale.set(0.075, 0.07, rampLength * 0.94);
    }
    const rampTreadGeo = geometry(new T.BoxGeometry(1.40, 0.055, 0.075));
    // Worn grit strips with exposed fastener heads and short safety marks.
    // Local coordinates remain attached to the moving, instanced treads.
    const gripStrip=material(new T.MeshStandardMaterial({
      color:0x78716a,metalness:.51,roughness:.64,map:groundMap
    }));
    gripStrip.onBeforeCompile=shader=>{
      shader.fragmentShader=shader.fragmentShader.replace('#include <map_fragment>',`
        vec2 uvStrip=vMapUv*(${regolithSpan}/${terrainSize}.);
        vec2 d=abs(uvStrip-.5);
        float fleck=texture2D(map,uvStrip*vec2(1.7,.096)).r-.5;
        float edge=smoothstep(.25,.47,d.y);
        vec3 coat=mix(diffuseColor.rgb,vec3(.53,.18,.037),smoothstep(.382,.391,d.x));
        float stud=length((d-vec2(.458,0.))*vec2(18.67,1.));
        coat*=.74+.87*fleck+.53*edge;
        coat=mix(coat,vec3(.046),1.-smoothstep(.135,.20,stud));
        diffuseColor.rgb=mix(coat,vec3(.42),1.-smoothstep(.066,.122,stud));
      `);
    };
    const rampTreads = new T.InstancedMesh(rampTreadGeo, gripStrip, 11);
    const rampInstance = new T.Object3D();
    for (let i = 0; i < 11; i++) {
      const along = 0.08 + i * (rampLength - 0.16) / 10;
      rampInstance.position.set(0, -0.0275, along);
      rampInstance.rotation.set(0, 0, 0);
      rampInstance.scale.set(1, 1, 1);
      rampInstance.updateMatrix();
      rampTreads.setMatrixAt(i, rampInstance.matrix);
      rampTreads.setColorAt(i,new T.Color().setScalar(.68+.23*Math.sin(i*7.14)+i*.029));
    }
    rampTreads.instanceMatrix.needsUpdate = true;
    rampPivot.add(rampTreads);

    // Handrails fold inward against the outside of the door when stowed.
    // Only group 0 (the wall) of this shared cylinder is exposed. Each
    // 23 mm end stays inside either the deck or the 38 mm rail as it
    // folds. Keep both caps for the other users of this geometry.
    const rampPosts = new T.InstancedMesh(cylGeo, [palette.shipDark], 14);
    const railFinish=material(new T.MeshStandardMaterial({color:0xb2673d,metalness:.33,roughness:.65}));
    const rampRails = new T.InstancedMesh(cylGeo, railFinish, 4);
    rampPivot.add(rampPosts, rampRails);
    const railHeight = 0.42;
    const railX = 0.69;
    const postPositions = [];
    for (const side of [-1, 1]) {
      for (let i = 0; i < 7; i++) postPositions.push({ side: side, z: 0.14 + i * (rampLength - 0.28) / 6 });
    }
    const railBars = [];
    for (const side of [-1, 1]) {
      railBars.push({ side: side, height: railHeight, radius: 0.038 });
      railBars.push({ side: side, height: 0.19, radius: 0.026 });
    }
    const rampHinges = geometry(new T.CylinderGeometry(0.075, 0.075, 0.20, 12));
    for (const side of [-1, 1]) {
      const hinge = mesh(ship, rampHinges, palette.copper, side * 0.54, 1.02, 2.10);
      hinge.rotation.z = Math.PI / 2;
    }

    function setRamp(open) {
      const amount = clamp(Number(open) || 0, 0, 1);
      if(rampPivot.userData.open===amount)return;
      rampPivot.userData.open=amount;
      rampPivot.rotation.x = -Math.PI / 2 + amount * (rampOpenAngle + Math.PI / 2);
      const drop=rampLength*Math.sin(rampPivot.rotation.x);
      const reach=rampLength*Math.cos(rampPivot.rotation.x)+drop*solarX;
      const hinge=rampPivot.position;
      deckProjection.set(hinge.z-hinge.y*solarX,-hinge.y*solarZ,
        1/(Math.abs(reach)<.001?.001:reach),drop*solarZ);
      rampTreads.visible = amount > 0.18;
      const fold = (1 - amount) * Math.PI / 2;
      let index = 0;
      for (const item of postPositions) {
        const side = item.side;
        const height = railHeight;
        rampInstance.position.set(
          side * railX - side * height * 0.5 * Math.sin(fold),
          -0.09 + height * 0.5 * Math.cos(fold),
          item.z
        );
        rampInstance.rotation.set(0, 0, side * fold);
        rampInstance.scale.set(0.046, height, 0.046);
        rampInstance.updateMatrix();
        rampPosts.setMatrixAt(index++, rampInstance.matrix);
      }
      index = 0;
      for (const item of railBars) {
        const y = item.height * Math.cos(fold) - 0.09;
        const x = item.side * railX - item.side * item.height * Math.sin(fold);
        rampInstance.position.set(x, y, rampLength * 0.5);
        rampInstance.rotation.set(Math.PI / 2, 0, 0);
        rampInstance.scale.set(item.radius * 2, rampLength - 0.20, item.radius * 2);
        rampInstance.updateMatrix();
        rampRails.setMatrixAt(index++, rampInstance.matrix);
      }
      rampPosts.instanceMatrix.needsUpdate = true;
      rampRails.instanceMatrix.needsUpdate = true;
      return amount;
    }
    setRamp(phase === 'surface' ? 1 : 0);

    // Main lower tanks and thrusters.
    // Hollow, recessed bell with a short rolled lip. All four engines
    // still instance one static mesh. The powered throat shares the jet draw.
    const bellProfile=[[0,.08],[.15,.08],[.19,-.045],[.341,-.328],
      [.354,-.34],[.392,-.34],[.4,-.316],[.382,-.295],[.243,-.04],
      [.243,.006],[.314,.027],[.33,.055],[.33,.34]];
    const engineHousingGeo=geometry(new T.LatheGeometry(
      bellProfile.map(([r,y])=>new T.Vector2(r,y)),16));
    // One draw for the four exhaust streams and the low cloud of displaced soil.
    // Each stream starts at the lower edge of its bell. The ground moves in
    // ship space as the lander climbs. The effect uses no additional lights or maps.
    const jetState=new T.Vector4(0,0,0,0);
    let lastWash=0, lastWashTime=-2, wakeTick=0;
    const plumeIndices=4*3*6;
    const jets=(()=>{
      const count=mobile?64:96;
      const pos=[],uv=[],seed=[],indices=[];
      function quad(x,y,z,kind,jitter,spread){
        const first=pos.length/3;
        for(let k=0;k<4;k++){
          pos.push(x,y,z);
          uv.push(k===0||k===3?-1:1,k<2?-1:1);
          seed.push(kind,jitter,spread);
        }
        indices.push(first,first+1,first+2,first,first+2,first+3);
      }
      // Independent deterministic phases leave the deposit and terrain seed intact.
      for(let i=0;i<count;i++){
        const a=i*2.39996323;
        quad(Math.cos(a),0,Math.sin(a),0,(i*.75487767)%1,(i*.56984029+.37)%1);
      }
      for(let i=0;i<4;i++){
        const a=Math.PI/4+i*Math.PI/2;
        const x=Math.cos(a)*.78,z=Math.sin(a)*.78;
        mesh(ship,engineHousingGeo,palette.shipDark,x,.55,z);
        quad(x,.22,z,3,i*.237,.5);
        quad(x,.55-.68/2,z,1,i*.237,.5);
        quad(x,.55-.68/2,z,2,i*.237,.5);
      }
      const geo=new T.BufferGeometry();
      geo.setAttribute('position',new T.Float32BufferAttribute(pos,3));
      geo.setAttribute('uv',new T.Float32BufferAttribute(uv,2));
      geo.setAttribute('jetSeed',new T.Float32BufferAttribute(seed,3));
      geo.setIndex(indices);
      const mat=material(new T.ShaderMaterial({
        transparent:true,depthWrite:false,uniforms:{state:{value:jetState}},
        vertexShader:`
          attribute vec3 jetSeed;
          uniform vec4 state;
          varying vec2 q;
          varying vec4 tint;
          varying float kind;
          void main(){
            float seconds=state.x, height=state.y, power=state.z, wash=state.w;
            float phase=jetSeed.y, span=jetSeed.z;
            kind=jetSeed.x;
            q=uv;
            vec4 v;
            if(kind<.5){
              if(wash<=0.){gl_Position=vec4(2.,2.,2.,1.);return;}
              float life=fract(phase+seconds*(.49+.52*span));
              float drift=life*(1.45-.45*life);
              float d=.68+drift*(3.5+3.*span);
              vec3 p=position*d;
              p.x+=.63*life*life;
              p.y=-height+.07+life*(1.-life)*(.52+1.18*span);
              ${remote?'':`
              // Fine dust moves faster than the heavier near-ground sheet.
              float fine=span*span;
              p.xz+=vec2(.83,-.22)*life*life;
              p.y+=life*(1.-life)*(.35+1.65*fine);
              `}
              v=modelViewMatrix*vec4(p,1.);
              float size=(.47+.79*span)*(.5+drift);
              v.xy+=uv*size*vec2(1.,.26+.27*span);
              tint=vec4(mix(vec3(.31,.16,.085),vec3(.67,.4,.23),span),
                .38*wash*smoothstep(0.,.18,life)*(1.-smoothstep(.32,1.,life)));
              ${remote?'':`
              float sun=.5+.5*dot(position.xz,vec2(.8,-.6));
              float warm=power*(1.-smoothstep(.8,3.7,d));
              tint.rgb*=.57+.52*sun+.22*life;
              tint.rgb+=vec3(.5,.21,.07)*warm;
              tint.a*=1.22-.24*span;
              q.x+=.28*q.y*(span-.5);
              `}
            }else{
              if(power<=0.){gl_Position=vec4(2.,2.,2.,1.);return;}
              float phaseAngle=phase*6.2831853;
              // Slow, small changes keep the exhaust readable during play.
              float pulse=.973+.018*sin(seconds*2.25+phaseAngle)
                +.009*sin(seconds*3.9+phaseAngle*1.7);
              v=modelViewMatrix*vec4(position,1.);
              if(kind>2.5){
                // Horizontal disc just inside the rim. Its normal faces down.
                v=modelViewMatrix*vec4(position+vec3(uv.x,0.,uv.y)*.343,1.);
                tint=vec4(1.,.45,.16,power*pulse);
              }else if(kind<1.5){
                float t=.5-.5*uv.y;
                float groundLimit=max(0.,height+.21);
                float reach=min(groundLimit,(.7+2.35*power)*pulse);
                vec3 up=modelViewMatrix[1].xyz;
                vec2 right=normalize(vec2(up.y,-up.x));
                v.xyz-=up*(reach*t);
                float spread=(.34+.4*t)*(1.+.032*sin(seconds*2.7+phaseAngle+1.4*t)*t);
                float bend=.012*sin(seconds*1.85+phaseAngle+2.1*t)*t*t;
                v.xy+=right*(uv.x*spread+bend);
                q.y=t;
                tint=vec4(1.,.62,.34,power*pulse);
              }else{
                float glowPulse=.99+.01*sin(seconds*2.25+phaseAngle);
                v.xy+=uv*(.51+.18*power)*glowPulse;
                tint=vec4(1.,.53,.22,.38*power*pulse);
              }
            }
            gl_Position=projectionMatrix*v;
          }`,
        fragmentShader:`
          varying vec2 q;
          varying vec4 tint;
          varying float kind;
          void main(){
            float m=max(0.,1.-dot(q,q));
            vec4 light=tint;
            if(kind>2.5){
              light.rgb=mix(vec3(1.8,.34,.08),vec3(3.1,2.35,1.48),m*m);
              light.a*=smoothstep(0.,.18,m);
            }else if(kind>.5 && kind<1.5){
              float r=max(0.,1.-q.x*q.x);
              float softEdge=pow(r,.62);
              float sheath=softEdge*(1.-smoothstep(.76,1.,q.y));
              float mantle=r*r*(1.-smoothstep(.58,.98,q.y));
              float core=r*r*r*(1.-smoothstep(.22,.90,q.y));
              float plume=clamp(.69*core+.23*mantle+.11*sheath,0.,1.);
              light.rgb=mix(vec3(1.08,.28,.075),vec3(2.55,1.82,1.10),core);
              light.a*=plume;
            }else light.a*=m*m;
            gl_FragColor=light;
            #include <tonemapping_fragment>
            #include <colorspace_fragment>
          }`
      }));
      const cloud=mesh(ship,geo,mat);
      cloud.userData.soilIndices=count*6;
      cloud.frustumCulled=false;
      return cloud;
    })();
    // Splay the two forward legs away from the airlock. Keep the pin,
    // foot and shock absorber on the same radial line and retain the
    // original support radius. Ship-local +Z points down the ramp.
    const forwardLeg=Math.PI/3,legRadius=1.22*Math.SQRT2;
    const legSide=legRadius*Math.sin(forwardLeg),legFront=legRadius*Math.cos(forwardLeg);
    const landingPoints = [
      [-legSide, legFront], [legSide, legFront], [-1.22, -1.22], [1.22, -1.22]
    ];
    // Both the walk solver and the return planner use the same suit clearance.
    // A four metre cell holds only the disks whose bounds cross it. The local
    // walking square spans 25 cells per axis, inside the key stride of 32.
    function indexWalkRocks(records,shipAt,deposit,landingPoints){
      const cells=new Map(), disks=[], corners=[];
      const cell=v=>Math.floor(v*.25);
      function insert(x,z,r){
        const disk={x,z,r};
        disks.push(disk);
        for(let j=cell(z-r);j<=cell(z+r);j++){
          for(let i=cell(x-r);i<=cell(x+r);i++){
            const key=j*32+i;
            let bucket=cells.get(key);
            if(!bucket){bucket=[];cells.set(key,bucket);}
            bucket.push(disk);
          }
        }
      }
      for(const rock of records)insert(rock.x,rock.z,rock.radius);
      // Do not leave a slot between stones narrower than the clearance
      // on both sides of a return path. Round off these pinch points so
      // a restored player slides to the same side as an approaching one.
      for(let i=0;i<records.length;i++){
        const a=disks[i];
        for(let j=0;j<i;j++){
          const b=disks[j],dx=b.x-a.x,dz=b.z-a.z,d2=dx*dx+dz*dz;
          if(d2>(a.r+b.r+.15)**2 || d2<(a.r+b.r-.15)**2)continue;
          const t=.5+.5*(a.r-b.r)/Math.sqrt(d2);
          insert(a.x+t*dx,a.z+t*dz,Math.min(a.r,b.r)*.55);
        }
      }
      // The landing gear can share an edge with a boulder. Resolve all
      // of the disks together so pushing off a leg cannot enter the rock.
      insert(shipAt.x,shipAt.z,2.36);
      insert(deposit.x,deposit.z,1.65);
      for(const pad of landingPoints)insert(shipAt.x+pad[1]*1.72,shipAt.z-pad[0]*1.72,.97);
      function inside(x,z,d){
        const dx=x-d.x,dz=z-d.z;
        return dx*dx+dz*dz<d.r*d.r-1e-10;
      }
      function blocked(x,z){
        const bucket=cells.get(cell(z)*32+cell(x));
        if(bucket)for(let i=0;i<bucket.length;i++)if(inside(x,z,bucket[i]))return true;
        return false;
      }
      // At overlapping boulders a radial push can enter the next rock.
      // Save the exposed intersections of their clearance circles once.
      for(let i=0;i<disks.length;i++){
        const a=disks[i];
        for(let j=0;j<i;j++){
          const b=disks[j], dx=b.x-a.x,dz=b.z-a.z, d2=dx*dx+dz*dz;
          if(d2>=(a.r+b.r)**2 || d2<=(a.r-b.r)**2)continue;
          const along=(a.r*a.r-b.r*b.r+d2)/(2*d2);
          const across=Math.sqrt(Math.max(0,a.r*a.r/d2-along*along));
          for(let sign=-1;sign<=1;sign+=2){
            const x=a.x+along*dx-sign*across*dz,z=a.z+along*dz+sign*across*dx;
            if(!blocked(x,z))corners.push({x,z});
          }
        }
      }
      function resolve(p,oldX,oldZ){
        const x=p.x,z=p.z;
        if(!blocked(x,z))return;
        // A regular step can always fall back to the last safe footprint.
        // For a restored position inside rock, find the nearest exposed edge.
        let bx=oldX,bz=oldZ,best=blocked(oldX,oldZ)?Infinity:(oldX-x)**2+(oldZ-z)**2;
        for(let i=0;i<disks.length;i++){
          const d=disks[i];
          if(!inside(x,z,d))continue;
          const dx=x-d.x,dz=z-d.z,len=Math.hypot(dx,dz);
          const dist=(d.r-len)**2;
          if(dist>=best)continue;
          const tx=d.x+(len?dx*d.r/len:(d.x===shipAt.x||d.x>0?-d.r:d.r)),tz=d.z+(len?dz*d.r/len:0);
          if(!blocked(tx,tz)){bx=tx;bz=tz;best=dist;}
        }
        for(let i=0;i<corners.length;i++){
          const c=corners[i],dist=(c.x-x)**2+(c.z-z)**2;
          if(dist<best){bx=c.x;bz=c.z;best=dist;}
        }
        p.x=bx;p.z=bz;
      }
      return {disks,resolve};
    }
    const walkRocks=indexWalkRocks(rockRecords,shipAt,deposit,landingPoints);

    const feet = [];
    if(split)yield;
    // One indexed, vertex-coloured assembly serves every load-bearing leg.
    const landingGearGeometry=geometry(new T.BufferGeometry());
    const gearPositions=[],gearColors=[],gearIndices=[];
    const gearTones={
      rubber:new T.Color(0x464d4b),
      graphite:new T.Color(0x4b5452),
      shadow:new T.Color(0x363c3b),
      steel:new T.Color(0x9aa19e),
      brightSteel:new T.Color(0xb2b6af),
      bronze:new T.Color(0x92654b),
      dust:new T.Color(0x735640),
      pad:new T.Color(0x515754)
    };
    function gearVertex(point,tone,shade=1){
      const index=gearPositions.length/3;
      gearPositions.push(point[0],point[1],point[2]);
      gearColors.push(tone.r*shade,tone.g*shade,tone.b*shade);
      return index;
    }
    function gearRing(center,u,v,ru,rv,sides=8){
      const ring=[];
      for(let j=0;j<sides;j++){
        const angle=j*2*Math.PI/sides;
        ring.push([
          center[0]+u[0]*Math.cos(angle)*ru+v[0]*Math.sin(angle)*rv,
          center[1]+u[1]*Math.cos(angle)*ru+v[1]*Math.sin(angle)*rv,
          center[2]+u[2]*Math.cos(angle)*ru+v[2]*Math.sin(angle)*rv
        ]);
      }
      return ring;
    }
    function gearPanel(a,b,c,d,tone,shade=1){
      // Give each machined facet its own vertices. This keeps the shoulder
      // color and face normal crisp, with no interpolated plastic-looking band.
      const first=gearVertex(a,tone,shade);
      const second=gearVertex(b,tone,shade);
      const third=gearVertex(c,tone,shade);
      const fourth=gearVertex(d,tone,shade);
      gearIndices.push(first,second,third,first,third,fourth);
    }
    function gearJoin(a,b,tone,lowShade=1,highShade=1){
      // Reuse each ring vertex across its round surface. This keeps the shaft
      // smooth around its circumference while every material shoulder stays sharp.
      const low=a.map(point=>gearVertex(point,tone,lowShade));
      const high=b.map(point=>gearVertex(point,tone,highShade));
      for(let j=0;j<a.length;j++){
        const next=(j+1)%a.length;
        gearIndices.push(low[j],low[next],high[next],low[j],high[next],high[j]);
      }
    }
    function gearCap(ring,center,tone,positive,shade=.88){
      const middle=gearVertex(center,tone,shade);
      const rim=ring.map(point=>gearVertex(point,tone,shade));
      for(let j=0;j<rim.length;j++){
        const next=(j+1)%rim.length;
        if(positive)gearIndices.push(middle,rim[j],rim[next]);
        else gearIndices.push(middle,rim[next],rim[j]);
      }
    }
    function gearProfile(profile,pointAt,u,v,sides=8,capStart=true,capEnd=true){
      const rings=profile.map(section=>gearRing(pointAt(section),u,v,section.radius,section.radius,sides));
      for(let j=0;j<rings.length-1;j++){
        const a=profile[j],b=profile[j+1];
        // Recessed folds collect less sky light than the outer lips.
        const fold=b.tone===gearTones.rubber||b.tone===gearTones.shadow;
        const lo=fold&&a.radius<.1?.68:.92;
        const hi=fold&&b.radius<.1?.68:1.04;
        gearJoin(rings[j],rings[j+1],b.tone,lo,hi);
      }
      if(capStart)gearCap(rings[0],pointAt(profile[0]),profile[0].tone,false,.82);
      if(capEnd)gearCap(rings[rings.length-1],pointAt(profile[profile.length-1]),profile[profile.length-1].tone,true,.9);
    }
    function gearLug(z0,z1,outline,tone){
      const near=outline.map(point=>[point[0],point[1],z0]);
      const far=outline.map(point=>[point[0],point[1],z1]);
      for(let j=0;j<outline.length;j++){
        const next=(j+1)%outline.length;
        gearPanel(near[j],near[next],far[next],far[j],tone,.78);
      }
      const nearIds=near.map(point=>gearVertex(point,tone,.92));
      const farIds=far.map(point=>gearVertex(point,tone,.96));
      for(let j=1;j<outline.length-1;j++){
        gearIndices.push(nearIds[0],nearIds[j+1],nearIds[j]);
        gearIndices.push(farIds[0],farIds[j],farIds[j+1]);
      }
    }
    const footU=[1,0,0],footV=[0,0,-1];
    const dishProfile=[
      {y:0,rx:.30,rz:.24,tone:gearTones.rubber},
      {y:.035,rx:.39,rz:.31,tone:gearTones.dust},
      {y:.085,rx:.42,rz:.34,tone:gearTones.steel},
      {y:.145,rx:.42,rz:.34,tone:gearTones.brightSteel},
      {y:.205,rx:.35,rz:.28,tone:gearTones.bronze},
      {y:.135,rx:.245,rz:.195,tone:gearTones.shadow},
      {y:.145,rx:.16,rz:.13,tone:gearTones.pad}
    ];
    const dishRings=dishProfile.map(section=>gearRing([0,section.y,0],footU,footV,section.rx,section.rz,8));
    for(let j=0;j<dishRings.length-1;j++){
      const tone=j===2?gearTones.graphite:dishProfile[j+1].tone;
      gearJoin(dishRings[j],dishRings[j+1],tone,j===4?1.25:.87,j===4?.64:1.07);
    }
    gearCap(dishRings[0],[0,0,0],gearTones.rubber,false,.8);
    gearCap(dishRings[dishRings.length-1],[0,.145,0],gearTones.pad,true,.92);

    // Keep the gap under the shock link open so the ground shadow can pass through.
    const dishEnd=gearIndices.length;
    const radialStep=1.22*(1.72-1.1)*Math.SQRT2;
    const strutBase=[0,.145,0];
    const strutDelta=[-radialStep,1.44-strutBase[1],0];
    const strutLength=Math.hypot(strutDelta[0],strutDelta[1]);
    const strutAxis=[strutDelta[0]/strutLength,strutDelta[1]/strutLength,0];
    const strutU=[strutAxis[1],-strutAxis[0],0],strutV=[0,0,-1];
    const strutPoint=section=>[
      strutBase[0]+strutAxis[0]*section.t,
      strutBase[1]+strutAxis[1]*section.t,
      0
    ];
    gearProfile([
      {t:0,radius:.155,tone:gearTones.shadow},
      {t:.13,radius:.17,tone:gearTones.bronze},
      {t:.20,radius:.132,tone:gearTones.steel},
      {t:.68,radius:.132,tone:gearTones.graphite},
      {t:.76,radius:.152,tone:gearTones.brightSteel},
      {t:.83,radius:.152,tone:gearTones.bronze},
      {t:.90,radius:.112,tone:gearTones.shadow}
    ],strutPoint,strutU,strutV,8,true,true);
    gearProfile([
      {t:.77,radius:.073,tone:gearTones.steel},
      {t:.83,radius:.073,tone:gearTones.brightSteel},
      {t:1.22,radius:.071,tone:gearTones.steel},
      {t:1.39,radius:.078,tone:gearTones.brightSteel},
      {t:1.47,radius:.106,tone:gearTones.bronze},
      {t:1.61,radius:.106,tone:gearTones.steel}
    ],strutPoint,strutU,strutV,8,true,true);
    gearProfile([
      {t:.84,radius:.083,tone:gearTones.rubber},
      {t:.88,radius:.116,tone:gearTones.shadow},
      {t:.92,radius:.084,tone:gearTones.rubber},
      {t:.96,radius:.116,tone:gearTones.shadow},
      {t:1.00,radius:.084,tone:gearTones.rubber},
      {t:1.04,radius:.116,tone:gearTones.shadow},
      {t:1.08,radius:.084,tone:gearTones.rubber},
      {t:1.12,radius:.105,tone:gearTones.rubber}
    ],strutPoint,strutU,strutV,8,false,false);

    const strutEnd=gearIndices.length;
    const clevisOutline=[[-1.17,1.36],[-.96,1.36],[-.92,1.41],[-.92,1.49],[-1.00,1.54],[-1.17,1.50]];
    gearLug(-.155,-.075,clevisOutline,gearTones.steel);
    gearLug(.075,.155,clevisOutline,gearTones.steel);
    const pinProfile=[
      {z:-.225,radius:.061,tone:gearTones.bronze},
      {z:-.19,radius:.061,tone:gearTones.brightSteel},
      {z:-.155,radius:.044,tone:gearTones.steel},
      {z:.155,radius:.044,tone:gearTones.steel},
      {z:.19,radius:.061,tone:gearTones.brightSteel},
      {z:.225,radius:.061,tone:gearTones.bronze}
    ];
    const pinX=-1.035,pinY=1.45;
    gearProfile(pinProfile,section=>[pinX,pinY,section.z],[1,0,0],[0,1,0],6,true,true);
    landingGearGeometry.setAttribute('position',new T.Float32BufferAttribute(gearPositions,3));
    landingGearGeometry.setAttribute('color',new T.Float32BufferAttribute(gearColors,3));
    landingGearGeometry.setIndex(gearIndices);
    landingGearGeometry.computeVertexNormals();
    compactSuitArrays(landingGearGeometry);
    landingGearGeometry.computeBoundingSphere();
    const landingGearMaterial=material(new T.MeshStandardMaterial({vertexColors:true,metalness:.46,roughness:.46}));
    for (const p of landingPoints) {
      const footX=p[0]*1.72,footZ=p[1]*1.72;
      const gear=mesh(ship,landingGearGeometry,landingGearMaterial,footX,0,footZ);
      gear.rotation.y=-Math.atan2(footZ,footX);
      feet.push(gear);
    }
    const sideBeacon = mesh(ship, geometry(new T.CylinderGeometry(0.09, 0.09, 0.37, 10)), palette.cyan, -1.45, 3.0, 0.1);
    sideBeacon.material.emissiveIntensity = 1.1;
    const shipLamp = new T.PointLight(0xffc78e, 1.35, 9, 2);
    shipLamp.position.set(0, 2.8, 2.3);
    ship.add(shipLamp);
    // Bake once before batching, while the individual gear, hull and
    // pressure cap still have their own world transforms.
    function projectLander(){
      ship.updateMatrixWorld(true);
      const raster=shadowProjector(maskSize);
      const x0=shipAt.x-7,z0=shipAt.z-4;
      for(const part of ship.children){
        if(!part.isMesh||part.isInstancedMesh||part.material.transparent)continue;
        if(part.geometry===landingGearGeometry){
          raster(part.geometry,part.matrixWorld,x0,z0,maskScale,0,0,ship.position.y,padPixels,true,0,dishEnd);
          raster(part.geometry,part.matrixWorld,x0,z0,maskScale,0,0,ship.position.y,padPixels,true,dishEnd,strutEnd);
          raster(part.geometry,part.matrixWorld,x0,z0,maskScale,0,0,ship.position.y,padPixels,true,strutEnd);
        }else if(part.material===rigMaterial){
          for(const piece of part.userData.rigShadowRanges){
            raster(part.geometry,part.matrixWorld,x0,z0,maskScale,0,0,ship.position.y,padPixels,true,piece.start,piece.end);
          }
        }else if(part===collarMesh){
          // Each ring has a separate silhouette in the shadow mask.
          let start=0;
          for(const count of collarCounts){
            raster(part.geometry,part.matrixWorld,x0,z0,maskScale,0,0,ship.position.y,padPixels,true,start,start+count);
            start+=count;
          }
        }else raster(part.geometry,part.matrixWorld,x0,z0,maskScale,0,0,ship.position.y,padPixels,true);
      }
      for(let j=0;j<maskSize;j++){
        for(let i=0;i<maskSize;i++){
          const x=(i+.5)/maskScale-7,z=(j+.5)/maskScale-4;
          const dx=(i+.5)/maskSize-.5,dz=(j+.5)/maskSize-.5;
          const k=4*(j*maskSize+i);
          padPixels[k+1]=184*(1-smoothRamp(Math.sqrt(dx*dx+dz*dz)*2))**1.5;
          padPixels[k+2]=152*(1-smoothRamp((x*x+z*z)/8));
        }
      }
      for(const pad of feet){
        const cx=(pad.matrixWorld.elements[12]-x0)*maskScale-.5;
        const cz=(pad.matrixWorld.elements[14]-z0)*maskScale-.5;
        for(let j=Math.floor(cz)-7;j<=Math.ceil(cz)+7;j++){
          for(let i=Math.floor(cx)-7;i<=Math.ceil(cx)+7;i++){
            const q=((i-cx)**2+(j-cz)**2)/49;
            const k=4*(j*maskSize+i)+2;
            padPixels[k]=Math.max(padPixels[k],255*(1-smoothRamp(q)));
          }
        }
      }
      shadowMap.needsUpdate=true;
    }
    if(split)yield;
    projectLander();
    function updateEngines(){
      enginePool.w=0;
      if(phase==='surface'){jets.visible=false;return;}
      const flight=lift>0 && phase!=='egress';
      const throttle=flight?smoothRamp((clock-.48)/1.15)*smoothRamp(lift/.036)*
        (phase==='descent'?.62+.20*smoothRamp((24-lift)/23):1):0;
      // The wake takes time to settle after thrust stops. Ramp closure
      // precedes ignition on departure. Fade the wake as the bells climb.
      let wash=phase==='egress'?1-smoothRamp(phaseTime/1.45):
        flight?(1-smoothRamp(lift/6.5))*(phase==='ascent'?smoothRamp(lift/.18):1):0;
      if(!remote){
        if(throttle>0&&lift<6.5){
          const r=.61+lift*.39;
          enginePool.z=1/(r*r);
          enginePool.w=2.55*throttle*(1-smoothRamp(lift/6.5))/(1+.37*lift*lift);
        }
        // Track elapsed simulation time since the last driven wake. Failed
        // touchdown writes must neither erase it nor restart it on retry.
        const residual=lastWash*(1-smoothRamp((jetState.x-lastWashTime)/1.45));
        const dt=Math.min(.06,Math.max(0,jetState.x-wakeTick));
        wakeTick=jetState.x;
        const drive=flight?(1-smoothRamp(lift/6.5))*smoothRamp(lift/.065):0;
        // A late abort can relight the jets within centimetres of the pad.
        const driven=Math.min(drive,jetState.w+dt*4.8);
        if(driven>0&&driven>=residual){
          lastWash=driven;
          lastWashTime=jetState.x;
        }
        wash=Math.max(driven,residual);
      }
      jetState.set(jetState.x,lift,throttle,wash);
      jets.visible=throttle>0||wash>0;
      // Only draw ground particles within reach of the jets.
      const soil=jets.userData.soilIndices;
      jets.geometry.setDrawRange(wash>0?0:soil,(wash>0?soil:0)+(throttle>0?plumeIndices:0));
    }
    // Leave the carrier and keep following the same lander all the way
    // down. Use a separate camera layer, with the existing sun and fill.
    // The renderer keeps the orbital colour pass. Only depth is cleared.
    const landerEye = new T.PerspectiveCamera(camera.fov,1,.06,600);
    landerEye.layers.set(1);
    for(const o of scene.children)if(o.isLight){
      o.layers.enable(1);
      o.updateMatrixWorld();
    }
    const landerAxis = new T.Vector3(13,13.3,20);
    const landerCentre = new T.Vector3(shipAt.x,0,shipAt.z);
    let separationStart=.33;
    // Pitch the camera over the lander as the small asteroid rises into
    // view. Use the same continuous pitch profile in both camera paths.
    function bennuPitch(){
      return .56*smoothRamp((clock-1.84)/(entry-1.84))
        *(1-smoothRamp((clock-entry)/(approachEnd-entry)));
    }
    function placeBennu(rise,approach){
      // Scale about the eye to preserve the angular size of the asteroid.
      // The terrain then fits inside the existing 274 m sky dome without
      // moving the lander or reducing depth precision on the walking route.
      const fit=approach?210/(rise+lift+610):1;
      for(const part of [ground,remoteTerrain]){
        if(approach)part.layers.enable(1);
        else part.layers.disable(1);
        part.scale.setScalar(fit);
        part.position.copy(landerEye.position).multiplyScalar(1-fit);
        part.position.y-=rise*fit;
        part.updateMatrixWorld(true);
      }
    }
    function drawApproachLander(km,opacity){
      if(clock<=separationStart)return;
      const t=clamp((clock-separationStart)/(entry-separationStart),0,1);
      const f=smoothRamp(t),remain=1-f;
      ship.position.y=heightAt(shipAt.x,shipAt.z)+lift;
      updateEngines();
      ship.updateMatrixWorld(true);
      landerCentre.y=ship.position.y+1.7;
      // Approach along the final sightline. Keep the hull at full scale
      // and settle into the field camera's exact position at 880 m.
      if(bennu){
        const radius=Math.hypot(13,20),angle=Math.atan2(13.3,radius)+bennuPitch();
        const distance=Math.hypot(radius,13.3)*(1+3.6*remain*remain);
        landerEye.position.set(13*distance*Math.cos(angle)/radius,distance*Math.sin(angle),
          20*distance*Math.cos(angle)/radius).add(landerCentre);
      }else landerEye.position.copy(landerCentre).addScaledVector(landerAxis,1+3.6*remain*remain);
      landerEye.lookAt(landerCentre);
      landerEye.aspect=Math.max(1,host.clientWidth||window.innerWidth||1)/Math.max(1,host.clientHeight||window.innerHeight||1);
      landerEye.updateProjectionMatrix();
      landerEye.projectionMatrix.elements[8]=landerEye.aspect<.94?-.32*remain:0;
      // The carrier moves above the frame. Allow a slow build to pick
      // up the lander from that higher position without stopping flight.
      const release=smoothRamp(Math.min(1,separationStart/(entry*.32)));
      const height=2*release-(landerEye.aspect<.94?.48:.34);
      landerEye.projectionMatrix.elements[9]=-height*remain*remain;
      landerEye.projectionMatrixInverse.copy(landerEye.projectionMatrix).invert();
      // Draw the atmosphere behind the lander. Interpolate only the
      // background while the carrier camera crosses the mapping scales.
      if(opacity>0){
        skyDome.layers.enable(1);
        skyDome.position.copy(landerEye.position);
        skyDome.scale.setScalar(1);
        skyDome.updateMatrixWorld(true);
        skyMat.blending=T.CustomBlending;
        skyMat.uniforms.skyOpacity.value=opacity;
        skyMat.uniforms.mapWeight.value=basin?smoothRamp(mappedFor/.24):0;
        skyMat.uniforms.galeMix.value=basin?1:smoothRamp((km-1.)/3.);
        skyMat.uniforms.eyeRise.value=Math.max(0,km*1000-lift);
      }else skyDome.layers.disable(1);
      // Until the sky handoff the limb is below the frame. Avoid
      // compiling a translucent variant of the opaque ground shader.
      const showTerrain=bennu&&opacity===1;
      if(showTerrain)placeBennu(Math.max(0,km*1000-lift),true);
      const background=scene.background,auto=scene.matrixWorldAutoUpdate;
      const mapping=renderer.toneMapping,exposure=renderer.toneMappingExposure;
      const near=scene.fog.near,far=scene.fog.far;
      try{
        scene.background=null;
        scene.matrixWorldAutoUpdate=false;
        const haze=smoothRamp((lift-24)/105);
        scene.fog.near=basin?lerp(21,78,haze):21+140*remain;
        scene.fog.far=basin?lerp(161,Math.hypot(1450,lift+15),haze):161+140*remain;
        renderer.toneMapping=T.ACESFilmicToneMapping;
        renderer.toneMappingExposure=1.04;
        renderer.clearDepth();
        renderer.render(scene,landerEye);
      }finally{
        if(showTerrain)placeBennu(0,false);
        renderer.toneMapping=mapping;
        renderer.toneMappingExposure=exposure;
        scene.fog.near=near;scene.fog.far=far;
        scene.matrixWorldAutoUpdate=auto;
        scene.background=background;
      }
    }


    // The seam sits in a low, broken bedrock ledge with calcite traces and three recoverable clasts.
    if(split)yield;
    const depositRoot = group(scene, deposit.x, heightAt(deposit.x, deposit.z), deposit.z);
    const clastLayout = [
      [-0.56, 0.2, 0.49, 0.63, 0.49], [0.33, -0.24, 0.56, 0.72, 0.48], [0.82, 0.46, 0.36, 0.48, 0.39]
    ];
    // A pin belongs to this landing site in the current save. Ignore invalid
    // optional data without rejecting the player's inventory or mission.
    function validPin(p) {
      return p && Number.isFinite(p.x) && Number.isFinite(p.z) &&
        Math.abs(p.x) <= 48 && Math.abs(p.z) <= 48;
    }
    const savedPin = field.waypoints?.[siteId];
    let surfacePin = validPin(savedPin) ? { x: savedPin.x, z: savedPin.z } : null;
    function drawSurfacePin(c, scale) {
      let x = surfacePin.x * scale, y = surfacePin.z * scale;
      const px = player.x * scale, py = player.z * scale;
      c.save();
      c.beginPath();
      if (x * x + y * y > 104 * 104) {
        // Intersect the ray from the player with the dial. A chevron at the
        // edge shows direction only, so a distant pin cannot shrink the map.
        const dx = x - px, dy = y - py, length = Math.hypot(dx, dy);
        const ux = dx / length, uy = dy / length;
        const dot = px * ux + py * uy;
        const t = Math.sqrt(dot * dot + 104 * 104 - px * px - py * py) - dot;
        c.translate(px + t * ux, py + t * uy);
        c.rotate(Math.atan2(uy, ux));
        c.moveTo(-6, -9); c.lineTo(6, 0); c.lineTo(-6, 9);
      } else {
        c.translate(x, y);
        // Draw a halo at close range so the player, ship and seam stay legible.
        if (Math.hypot(x - px, y - py) < 23 ||
            Math.hypot(x - shipAt.x * scale, y - shipAt.z * scale) < 25 ||
            Math.hypot(x - deposit.x * scale, y - deposit.z * scale) < 20) {
          c.arc(0, 0, 20, 0, Math.PI * 2);
        } else {
          c.moveTo(0, 12);
          c.bezierCurveTo(-3, 8, -10, 1, -10, -4);
          c.arc(0, -4, 10, Math.PI, 2 * Math.PI);
          c.bezierCurveTo(10, 1, 3, 8, 0, 12);
          c.moveTo(2, -4); c.arc(0, -4, 2, 0, Math.PI * 2);
        }
      }
      c.lineCap = c.lineJoin = 'round';
      c.lineWidth = 7; c.strokeStyle = '#211836'; c.stroke();
      c.lineWidth = 4; c.strokeStyle = '#dabaff'; c.stroke();
      c.restore();
    }
    function drawOutpostSurface(c,outpostPin,outpostArrow) {
      // Keep both endpoints in view even when the player walks beyond the seam.
      const pixelsPerMetre = 101 / Math.max(6, Math.hypot(deposit.x,deposit.z)+1, Math.hypot(player.x,player.z));
      const minedClasts = Math.max(0, Math.min(clastLayout.length, Math.floor(Number(mined) || 0)));
      if (surfacePin) drawSurfacePin(c, pixelsPerMetre);
      outpostPin(c, shipAt.x * pixelsPerMetre, shipAt.z * pixelsPerMetre, 'ship');
      if(!scanned) outpostPin(c,deposit.x*pixelsPerMetre,deposit.z*pixelsPerMetre,"unknown");
      else for (let pass=0;pass<clastLayout.length;pass++) {
        const index=(pass+minedClasts+1)%clastLayout.length;
        const clast = clastLayout[index];
        const kind = index < minedClasts
          ? 'spent'
          : index === minedClasts && minedClasts < clastLayout.length
            ? 'goal'
            : 'dot';
        outpostPin(
          c,
          (deposit.x + clast[0]) * pixelsPerMetre,
          (deposit.z + clast[1]) * pixelsPerMetre,
          kind,
        );
      }
      outpostArrow(
        c,
        player.x * pixelsPerMetre,
        player.z * pixelsPerMetre,
        player.yaw,
      );
    }
// A surface course stays local to this landing until boarding is confirmed.

    addListener(ui.relayButton, 'click', function (event) {
      if (disposed || leaving || phase !== 'surface' || ui.fieldDialog.open || courseMapOpen || relayOpen || typeof createMars.relay !== 'function') {
        event.preventDefault();
        event.stopImmediatePropagation();
        return;
      }
      event.preventDefault();
      event.stopImmediatePropagation();
      relayOpen = true;
      releaseAll(true, false);
      saveSurfacePose();
      suit?.interrupt();
      const opened = createMars.relay(ui.relayButton, {
        report: true,
        items: [
          {id: 'vitals', label: 'Vitals', icon: 'vitals'},
          {id: 'map', label: 'Map', icon: 'map'},
          {id: 'bag', label: 'Cargo', icon: 'bag'},
          {id: 'book', label: 'Notes', icon: 'book'},
          {id: 'quests', label: 'Mission', icon: 'quests'},
          {id: 'ship', label: 'Ship', icon: 'ship'}
        ],
        hub: shipWalk || oxygen <= 10 || mined >= deposit.total || clay >= 3 ?
          {label:'Ship route',icon:'ship'} : scanned ? {label:'View cargo',icon:'bag'} : {label:'Scan',icon:'scan'},
        run: runRelayAction,
        resume() {
          relayOpen = false;
          releaseAll(true);
          if (!disposed && phase === 'surface') ui.relayButton.focus({preventScroll: true});
        }
      });
      if (opened !== true) relayOpen = false;
    }, true);

// Use the existing field report and live cargo. Only render the requested section.
    function runRelayAction(id) {
      if (disposed || leaving || phase !== 'surface') return;
      if (id === 'map') return ui.direction.querySelector('.outpost')?.click();
      if (id === 'hub') {
        if (shipWalk || oxygen <= 10 || mined >= deposit.total || clay >= 3) id = 'ship';
        else if (!scanned) return beginScan();
        else id = 'bag';
      }
      openFieldReport();
      if (!ui.fieldDialog.open) return;
      if (id === 'ship') return setReportView(true);
      if (id === 'tools') return;
      const view = ui.reportBody.querySelector('.siteReport');
      if (!view) return;
      const title = {vitals:'Suit vitals',bag:'Cargo',book:'Field notes',quests:'Mission'}[id];
      if (!title) return;
      ui.fieldDialog.querySelector('h2').textContent = title;
      ui.reportBody.setAttribute('aria-label',title);
      view.dataset.relayView=id;
      if (id === 'quests') {
        const task = document.createElement('section');
        task.className = 'relayTask';
        const name = document.createElement('h3');
        name.textContent = ui.questTitle.textContent;
        const detail = document.createElement('p');
        detail.textContent = ui.questNote.textContent;
        const tracking = document.createElement('button');
        tracking.type = 'button';
        tracking.dataset.fieldTracking = '';
        const status = document.createElement('p');
        status.dataset.fieldTrackingStatus = '';
        status.setAttribute('role', 'status');
        status.setAttribute('aria-live', 'polite');
        const updateTracking = () => {
          const free = !!createMars.freeExploration?.();
          const label = free ? 'Resume tracking' : 'Explore freely';
          tracking.textContent = label;
          tracking.setAttribute('aria-label', label);
          tracking.setAttribute('aria-pressed', String(free));
          return free;
        };
        const free = updateTracking();
        status.textContent = free ? 'Mission prompts are hidden.' : 'Mission prompts are active.';
        tracking.addEventListener('click', event => {
          event.preventDefault();
          event.stopPropagation();
          if (disposed || leaving || phase !== 'surface' || !ui.fieldDialog.open) return;
          if (typeof createMars.toggleFreeExploration !== 'function') {
            status.textContent = 'Free exploration is unavailable.';
            return;
          }
          locating = false;
          const persisted = createMars.toggleFreeExploration();
          const nextFree = updateTracking();
          if (nextFree && ui.message.classList.contains('missionPrompt')) {
            messageTime = 0;
            ui.message.classList.remove('is-visible');
          }
          status.textContent = persisted
            ? nextFree ? 'Mission prompts are hidden.' : 'Mission prompts are active.'
            : 'Could not save this preference. It applies until reload.';
        });
        task.append(name, detail, tracking, status);
        view.prepend(task);
      }
    }


    function showCourseMap(canvas){
      if(disposed||leaving||phase!=='surface'||ui.fieldDialog.open||courseMapOpen||relayOpen)return
      releaseAll(true,false)
      saveSurfacePose()
      suit?.interrupt()
      courseMapOpen=true
      createMars.chart(canvas,{
        hasRoute:!!pendingFlight,
        resume(){
          courseMapOpen=false
          if(!disposed)canvas.focus({preventScroll:true})
        },
        ship(){
          openFieldReport()
          if(ui.fieldDialog.open)setReportView(true)
        },
        cancel(){
          pendingFlight=null
          cancelShipWalk()
          showMessage('Course cancelled.')
        },
        plan(name,go){
          if(phase!=='surface'||disposed||leaving)return
          if(shipWalk?.pin)cancelShipWalk()
          if(distanceToShip()>2.9&&!shipWalk)useBoardButton()
          if(!shipWalk&&distanceToShip()>2.9){pendingFlight=null;return}
          pendingFlight={name,go}
          showMessage('Board to fly to '+name+'.')
          updateHud(0)
        }
      })
    }
    const paintOutpost = createMars.outpost?.(ui.direction,"Landing site and ship",drawOutpostSurface,showCourseMap);
    const bedrock = group(depositRoot, 0, 0.005, 0);
    bedrock.rotation.y = -0.31;
    bedrock.scale.set(coreWorld?1.48:1.65, coreWorld?0.14:0.215, coreWorld?0.98:1.1);
    const bedrockGeometry = makeRockGeometry(rockSeeds[2], 9);
    const bedrockPosition = bedrockGeometry.attributes.position;
    const bedrockColor = bedrockGeometry.attributes.color;
    for (let i = 0; i < bedrockPosition.count; i++) {
      const x = bedrockPosition.getX(i), y = bedrockPosition.getY(i), z = bedrockPosition.getZ(i);
      const edge = 1 - smoothRamp((Math.abs(y) - 0.08) / 0.62);
      const angle = Math.atan2(z, x);
      const warp = geologyNoise(x * 0.23 + z * 0.15, z * 0.21 - x * 0.11, 2.4, 14309);
      const stratum = y + x * 0.085 - z * 0.075 + warp * 0.018;
      const phase = stratum * 17.5 + geologyNoise(x + z * 0.2, z - x * 0.15, 1.9, 14311) * 0.7;
      const layer = Math.sin(phase);
      const chips = geologyNoise(x * 2.1 + z * 0.32, z * 2.3 - x * 0.2, 5.6, 14329);
      const radial = 1 + edge * (0.070 * Math.tanh(layer * 3.1)
        + 0.012 * Math.sin(angle * 5 + 0.9) + 0.007 * Math.sin(angle * 11 + 1.8) + chips * 0.012);
      // Follow the measured soil at a broken, irregular rim. Keep the
      // support below each main clast at its original height.
      const lx=x*radial*1.65, lz=z*radial*1.1;
      const wx=deposit.x+lx*Math.cos(-.31)+lz*Math.sin(-.31);
      const wz=deposit.z-lx*Math.sin(-.31)+lz*Math.cos(-.31);
      const grade=(meshHeight(wx,wz)-depositRoot.position.y)/.215;
      // The clast footprints use local metres. Apply the ledge's
      // rotation and scale before computing the distance from each foot.
      let distance=Infinity;
      for(const c of clastLayout){
        const dx=(wx-deposit.x-c[0])/c[2],dz=(wz-deposit.z-c[1])/c[4];
        distance=Math.min(distance,Math.sqrt(dx*dx+dz*dz));
      }
      const worn=distance+.15*chips+.08*Math.sin(7*angle+warp);
      const weather=smoothRamp((worn-.97)/.88);
      bedrockPosition.setXYZ(i, x * radial, y + weather*(grade-1.12+.19*chips), z * radial);
      const joint = Math.pow(Math.max(0, 1 - Math.abs(layer)), 7);
      const dust = smoothRamp((y + 0.02) / 0.76)
        * (0.04 + Math.max(0, geologyNoise(x * 1.8, z * 1.8, 3.4, 14341)) * 0.02);
      const grain = geologyNoise(x * 2.7, z * 2.7, 6.2, 14351) * 0.022;
      const r = bedrockColor.getX(i) * (1 + grain + dust * 0.5 + Math.max(0, layer) * 0.085 - joint * 0.28);
      const g = bedrockColor.getY(i) * (1 + grain * 0.65 + dust + Math.max(0, layer) * 0.025 - joint * 0.34);
      const b = bedrockColor.getZ(i) * (1 + grain * 0.5 + dust * 1.45 - Math.max(0, layer) * 0.035 - joint * 0.28);
      const soilTone = .30*r + .52*g + .18*b;
      const soften = .9*smoothRamp((worn-.93)/.49);
      bedrockColor.setXYZ(i,
        lerp(r, soilTone*.60, soften),
        lerp(g, soilTone*1.02, soften),
        lerp(b, soilTone*1.54, soften));
      if (isCinder) {
        const mottle = geologyNoise(x * 1.9, z * 2.2, 3.1, 14357);
        const darkWeight = .77 + Math.max(0, layer) * .08;
        bedrockColor.setXYZ(i,
          lerp(bedrockColor.getX(i), cinderBasaltColor.r * (1 + mottle * .10), darkWeight),
          lerp(bedrockColor.getY(i), cinderBasaltColor.g * (1 + mottle * .08), darkWeight),
          lerp(bedrockColor.getZ(i), cinderBasaltColor.b * (1 + mottle * .06), darkWeight));
      }
      if (coreWorld) {
        bedrockColor.setXYZ(i,bedrockColor.getX(i)*.72,bedrockColor.getY(i)*.72,bedrockColor.getZ(i)*.72);
      }
    }
    bedrockPosition.needsUpdate = true;
    bedrockColor.needsUpdate = true;
    softenRockNormals(bedrockGeometry);
    mesh(bedrock, bedrockGeometry, rockMaterials[0]);
    const veinMaterial = material(new T.MeshStandardMaterial({ color: 0xa28a70, roughness: 0.96, metalness: 0, emissive: 0x080604, emissiveIntensity: 0.006 }));
    function makeConformingVein(surface, yOffset, phase, radius) {
      // Build a shallow, filled fracture on the actual eroded triangles.
      // The uneven light centre and darker shoulders read as mineral fill,
      // with no raised round cord above the rock.
      const ray=new T.Ray(), hit=new T.Vector3(), a=new T.Vector3(), b=new T.Vector3(), c=new T.Vector3();
      const shell=surface.attributes.position;
      const points = [];
      for (let i = 0; i <= 28; i++) {
        const t = -0.82 + i / 28 * 1.64;
        const x = t + Math.sin(t * 2.6 + phase) * 0.025 + Math.sin(t * 7.2 - phase) * 0.009;
        const z = yOffset + Math.sin(t * 4.1 + phase) * 0.061
          + Math.sin(t * 8.7 + phase * 1.9) * 0.019 + Math.sin(t * 13.3 - phase) * 0.006;
        const y = Math.sqrt(Math.max(0.08, 1 - x * x - z * z));
        ray.direction.set(x,y,z).normalize();
        for (let j=0;j<shell.count;j+=3) {
          a.fromBufferAttribute(shell,j);
          b.fromBufferAttribute(shell,j+1);
          c.fromBufferAttribute(shell,j+2);
          if (ray.intersectTriangle(a,b,c,false,hit)) {
            points.push(hit.clone());
            break;
          }
        }
      }
      const curve = new T.CatmullRomCurve3(points);
      const sections = 36, across = [-1, -.62, 0, .65, 1];
      const positions = [], colors = [], indices = [];
      const centre = new T.Vector3(), tangent = new T.Vector3(), normal = new T.Vector3(), side = new T.Vector3();
      const offset = new T.Vector3();
      const palette = (icy?[0x66899e,0xaed6e3,0xe5faff,0xb5dce9,0x6f9ca3]:remote?[0x34373e,0x989692,0xd0d3d5,0x56575c,0x272729]:isCinder
        ? [0x684321, 0x9c642d, 0xd09a44, 0xa96d30, 0x5d3d24]
        : [0x755743, 0x93806b, 0x9f9583, 0x91806c, 0x6f5140])
        .map((hex) => new T.Color(hex));
      for (let j = 0; j <= sections; j++) {
        const t = j / sections;
        curve.getPointAt(t, centre);
        curve.getTangentAt(t, tangent).normalize();
        normal.copy(centre).normalize();
        side.crossVectors(tangent, normal).normalize();
        if (side.lengthSq() < 0.01) side.set(0, 0, 1);
        const taper = smoothRamp(Math.min(t, 1 - t) * 7);
        const chips = .67 + .19 * Math.sin(t * 47 + phase) + .12 * Math.sin(t * 91 - phase * 1.7);
        const fractureRun = smoothRamp((.5 + .5 * Math.sin(t * 21 + phase) - .14) / .52);
        const halfWidth = radius * 1.45 * Math.max(.35, chips) * taper * fractureRun;
        // Small local bends keep the vein from looking like a drawn stripe.
        centre.addScaledVector(side, Math.sin(t * 23 + phase) * radius * .12);
        for (let k = 0; k < across.length; k++) {
          offset.copy(centre).addScaledVector(side, halfWidth * across[k]).addScaledVector(normal, .012);
          positions.push(offset.x, offset.y, offset.z);
          const tint = palette[k];
          colors.push(tint.r, tint.g, tint.b);
          if (j < sections && k < across.length - 1) {
            const a0 = j * across.length + k, b0 = a0 + across.length;
            // Across × along gives an outward-facing normal for the upper shell.
            indices.push(a0, a0 + 1, b0, a0 + 1, b0 + 1, b0);
          }
        }
      }
      const fracture = geometry(new T.BufferGeometry());
      fracture.setAttribute('position', new T.Float32BufferAttribute(positions, 3));
      fracture.setAttribute('color', new T.Float32BufferAttribute(colors, 3));
      fracture.setIndex(indices);
      fracture.computeVertexNormals();
      return fracture;
    }
    if(remote)veinMaterial.color.setHex(0xffffff);
    veinMaterial.vertexColors = true;
    veinMaterial.side = T.DoubleSide;
    veinMaterial.roughness = .995;
    veinMaterial.metalness = 0;
    veinMaterial.emissive.setHex(0x000000);
    veinMaterial.emissiveIntensity = 0;
    veinMaterial.needsUpdate = true;
    // Mineral beds follow the ledge and remain lifted above its fractured surface.
    for (let i = 0; i < 3; i++) {
      const line = mesh(bedrock, makeConformingVein(bedrockGeometry, -0.37 + i * 0.28, i * 1.7, 0.020), veinMaterial);
      line.material = veinMaterial;
    }
    if(split)yield;
    const clasts = [];
    const clastMeshes = [];
    const clastContacts = [];
    const workedFaces = [];
    const clastSeams = [];
    const cuts = [];
    function makeDepositClastGeometry(geo, seed, rockSeed) {
      const position = geo.attributes.position;
      const color = geo.attributes.color;
      for (let i = 0; i < position.count; i++) {
        const x = position.getX(i), y = position.getY(i), z = position.getZ(i);
        const invLength = 1 / Math.max(0.001, Math.hypot(x, y, z));
        const nx = x * invLength, ny = y * invLength, nz = z * invLength;
        const warp = geologyNoise(x + y * 0.27, z - y * 0.19, 2.8, seed + 101);
        const bedding = ny * 0.91 + nx * 0.13 - nz * 0.09;
        const phase = bedding * 14.2 + geologyNoise(nx, nz, 1.5, rockSeed + 7) * 2.5
          + geologyNoise(nx * 0.73 + ny * 0.19, nz * 0.79 - ny * 0.13, 3.6, rockSeed + 89) * 1.25;
        const layerBreak = 0.20 + 0.80 * smoothRamp((geologyNoise(nx * 1.2 + ny * 0.17,
          nz * 1.1 - ny * 0.21, 2.6, rockSeed + 97) + 0.18) / 0.82);
        const layer = Math.pow(Math.max(0, 0.5 + 0.5 * Math.cos(phase)), 3.5) * layerBreak;
        const jointField = geologyNoise(x + y * 0.18, z - y * 0.16, 4.8, seed + 121);
        const fracture = Math.pow(Math.max(0, 1 - Math.abs(jointField)), 7.5);
        const grain = geologyNoise(x * 2.4 + y * 0.3, z * 2.8, 7.1, seed + 127) * 0.034;
        const mineral = geologyNoise(x * 0.83 + y * 0.19, z * 0.91 - y * 0.14, 2.4, seed + 131);
        const ferric = geologyNoise(x * 1.61 - y * 0.12, z * 1.37 + y * 0.21, 4.2, seed + 137);
        const dust = smoothRamp((y + 0.08) / 0.72) * (0.035 + Math.max(0, warp) * 0.032);
        const occlusion = 1 - smoothRamp((y + 0.62) / 0.5);
        const paleMineral = Math.max(0, -ferric);
        color.setXYZ(i,
          color.getX(i) * (1 + grain + mineral * 0.05 + ferric * 0.02 + dust * 0.52 - layer * 0.33 - fracture * 0.25 - occlusion * 0.09 + Math.max(0, ferric) * 0.024),
          color.getY(i) * (1 + grain * 0.7 + mineral * 0.02 + dust * 1.05 - layer * 0.34 - fracture * 0.30 - occlusion * 0.11 + paleMineral * 0.05),
          color.getZ(i) * (1 + grain * 0.55 - mineral * 0.035 - ferric * 0.016 + dust * 1.4 - layer * 0.24 - fracture * 0.24 - occlusion * 0.09 + paleMineral * 0.075));
        if (isCinder) {
          const basaltMottle = geologyNoise(x * 1.7 + z * .2, z * 1.9, 3.2, seed + 173);
          const dustTone = clamp(.12 + dust * .45 + Math.max(0, basaltMottle) * .07, .08, .27);
          color.setXYZ(i,
            lerp(color.getX(i), cinderBasaltColor.r * (1 + basaltMottle * .11), .79 - dustTone * .18),
            lerp(color.getY(i), cinderBasaltColor.g * (1 + basaltMottle * .09), .79 - dustTone * .18),
            lerp(color.getZ(i), cinderBasaltColor.b * (1 + basaltMottle * .07), .79 - dustTone * .18));
          color.setXYZ(i,
            lerp(color.getX(i), cinderShelfColor.r, dustTone * .38),
            lerp(color.getY(i), cinderShelfColor.g, dustTone * .38),
            lerp(color.getZ(i), cinderShelfColor.b, dustTone * .38));
        }
      }
      color.needsUpdate = true;
      return geo;
    }
    // One rock per approach frame. Keep the contact bins in deposit order.
    for(let i=0;i<clastLayout.length;i++){
      if(split&&i)yield;
      const p=clastLayout[i];
      const item = group(depositRoot, p[0], 0.174, p[1]);
      const geoIndex = i % rockGeometries.length;
      const clastSeed = 18731 + i * 73;
      const stone = mesh(item, makeDepositClastGeometry(makeRockGeometry(rockSeeds[geoIndex],8), clastSeed, rockSeeds[geoIndex]), rockMaterials[[0, 2, 3][i]]);
      stone.scale.set(p[2], p[3], p[4]);
      // Keep only the triangles that meet the fracture plane. A slope
      // follows the local strata. Preserve the original exterior normals.
      const attrs = stone.geometry.attributes;
      const corners = [], edits = [];
      const cutColor = attrs.color;
      const patch = [new T.Vector3(),new T.Vector3(),new T.Vector3()];
      const n=new T.Vector3(),edge=new T.Vector3();
      for (let v=0; v<attrs.position.count; v+=3) {
        let changed = false;
        for (let lane=0; lane<3; lane++) {
          const q=patch[lane].fromBufferAttribute(attrs.position,v+lane);
          const cap=.43+.095*q.x-.061*q.z;
          if(q.y<cap-.07)continue;
          const cut=cap+.064*geologyNoise(q.x*1.2+q.z*.23,q.z*1.15-q.x*.18,2.8,clastSeed+151);
          if(q.y>cut){q.y=cut;changed=true;}
        }
        if(!changed)continue;
        n.subVectors(patch[1],patch[0]).cross(edge.subVectors(patch[2],patch[0])).normalize();
        for(let lane=0;lane<3;lane++){
          const vertex=v+lane, y=attrs.position.getY(vertex);
          const nx=attrs.normal.getX(vertex),ny=attrs.normal.getY(vertex),nz=attrs.normal.getZ(vertex);
          corners.push(vertex);
          // The weathered map and ambient light both carry a warm cast.
          // Strip the oxide tint only inside the cut. Keep its rim and grit.
          const q=patch[lane], exposure=smoothRamp((y-q.y)/.084);
          const layer=Math.cos(71*(q.y+.075*q.x-.052*q.z));
          const mineral=exposure*(.27+.06*layer+.042*geologyNoise(q.x,q.z,4.2,clastSeed+167));
          const r0=cutColor.getX(vertex),g0=cutColor.getY(vertex),b0=cutColor.getZ(vertex);
          const tint=stone.material.color;
          const r1=r0*(1-.62*exposure+mineral/tint.r);
          const g1=g0*(1-.62*exposure+mineral*1.24/tint.g);
          const b1=b0*(1-.62*exposure+mineral*1.45/tint.b);
          edits.push(y,patch[lane].y-y,nx,ny,nz,n.x-nx,n.y-ny,n.z-nz,
            r0,g0,b0,r1-r0,g1-g0,b1-b0);
        }
      }
      cuts.push({corners:new Uint16Array(corners),edits:new Float32Array(edits)});
      stone.rotation.set(0.055 * i, i * 0.49, 0.08 * (i - 1));
      const seamA = mesh(stone, makeConformingVein(stone.geometry, -0.24 + i * 0.11, 0.7 + i * 1.2, 0.030), veinMaterial);
      const seamB = mesh(stone, makeConformingVein(stone.geometry, 0.12 - i * 0.07, 2.3 + i * 0.9, 0.014), veinMaterial);
      seamA.renderOrder = seamB.renderOrder = 1;
      clastSeams.push([seamA, seamB]);
      item.updateMatrix();
      stone.updateMatrix();
      const transform = item.matrix.clone().multiply(stone.matrix);
      const position = stone.geometry.attributes.position;
      // Each of the 64 approach directions uses the same transformed
      // vertices. Transform an eligible point once and update every
      // direction in the original vertex order to preserve ties.
      const contacts = [];
      const scores = new Float64Array(64), dx = new Float64Array(64), dz = new Float64Array(64);
      for (let bin = 0; bin < 64; bin++) {
        const angle = bin / 64 * Math.PI * 2;
        dx[bin] = Math.cos(angle);
        dz[bin] = Math.sin(angle);
        scores[bin] = -Infinity;
        contacts.push(new T.Vector3(p[0], 0.2, p[1]));
      }
      const point = new T.Vector3();
      for (let j = 0; j < position.count; j++) {
        if (position.getY(j) < .32) continue;
        point.fromBufferAttribute(position, j).applyMatrix4(transform);
        const height = point.y * 1.12;
        for (let bin = 0; bin < 64; bin++) {
          const score = point.x * dx[bin] + point.z * dz[bin] + height;
          if (score > scores[bin]) {
            scores[bin] = score;
            contacts[bin].copy(point);
          }
        }
      }
      clasts.push(item);
      clastMeshes.push(stone);
      clastContacts.push(contacts);
      const workedRoot = group(depositRoot, p[0], 0.174, p[1]);
      workedRoot.visible = false;
      workedFaces.push(workedRoot);
    }
    // Cast once in ledge coordinates. Keeping the small chips on the
    // exposed shelf avoids hovering above the grade outside its rim.
    bedrock.updateMatrix();
    const ledgeInverse=bedrock.matrix.clone().invert();
    const ledgeRay=new T.Ray(new T.Vector3(),new T.Vector3(0,-1,0));
    const ledgeA=new T.Vector3(),ledgeB=new T.Vector3(),ledgeC=new T.Vector3(),ledgeHit=new T.Vector3();
    function shelfHeight(x,z){
      ledgeRay.origin.set(x,2,z).applyMatrix4(ledgeInverse);
      let y=meshHeight(deposit.x+x,deposit.z+z)-depositRoot.position.y;
      for(let n=0;n<bedrockPosition.count;n+=3){
        ledgeA.fromBufferAttribute(bedrockPosition,n);
        ledgeB.fromBufferAttribute(bedrockPosition,n+1);
        ledgeC.fromBufferAttribute(bedrockPosition,n+2);
        if(ledgeRay.intersectTriangle(ledgeA,ledgeB,ledgeC,false,ledgeHit))
          y=Math.max(y,ledgeHit.applyMatrix4(bedrock.matrix).y);
      }
      return y;
    }
    if(split)yield;
    // Chips shed by the lip of the outcrop. Use the spare slots in the
    // existing gravel draw. Keep this separate from newly extracted debris.
    {
      const select=seeded(41471), tint=new T.Color();
      for(let j=0;j<96 && pebbleCount<pebbles.instanceMatrix.count;j++){
        const zone=j%3,layout=clastLayout[zone],a=select()*Math.PI*2;
        const r=.89+.83*select(),x=layout[0]+r*layout[2]*Math.cos(a);
        const z=layout[1]+r*layout[4]*Math.sin(a);
        const size=.08+.49*Math.pow(select(),2.3);
        const base=shelfHeight(x,z);
        dummy.position.set(deposit.x+x,depositRoot.position.y+base+.008*size,deposit.z+z);
        dummy.rotation.set(.12*(select()-.5),a+1.1+.75*select(),.21*(select()-.5));
        dummy.scale.set(size*(1+.58*select()),size*(.44+.31*select()),size*(.58+.42*select()));
        dummy.updateMatrix();
        pebbles.setMatrixAt(pebbleCount,dummy.matrix);
        const dust=.34+select()*.60;
        pebbles.setColorAt(pebbleCount++,tint.setRGB(dust,dust*.94,dust*.90));
        imprint(deposit.x+x,deposit.z+z,.24*size,.19*size,.045*size,121);
      }
      pebbles.count=pebbleCount;
      // Include the chips from the drill site before freezing the bounds.
      finalisePebbles();
    }
    if(split)yield;
    // Bake direct-light occlusion on the ledge from the real clast triangles.
    // The two ends of each fracture have different silhouettes. Retain only
    // the ledge corners that change. No shadow pass or per-frame ray tests.
    function ledgeShadows() {
      const side=128, scale=side/4, sx=solar.x/solar.y, sz=solar.z/solar.y;
      const depth=new Float32Array(side*side);
      const receiver=new Float32Array(bedrockPosition.count*3);
      const a=new T.Vector3(), b=new T.Vector3(), c=new T.Vector3(), v=new T.Vector3();
      function project(p){
        p.x=(p.x-p.y*sx+2)*scale-.5;
        p.z=(p.z-p.y*sz+2)*scale-.5;
        return p;
      }
      for(let k=0;k<bedrockPosition.count;k++){
        project(v.fromBufferAttribute(bedrockPosition,k).applyMatrix4(bedrock.matrix)).toArray(receiver,3*k);
      }
      function raster(p,q,r){
        const ux=q.x-p.x, uz=q.z-p.z, vx=r.x-p.x, vz=r.z-p.z;
        const det=ux*vz-uz*vx;
        if(Math.abs(det)<1e-8)return;
        const x0=Math.max(0,Math.ceil(Math.min(p.x,q.x,r.x)));
        const x1=Math.min(side-1,Math.floor(Math.max(p.x,q.x,r.x)));
        const z0=Math.max(0,Math.ceil(Math.min(p.z,q.z,r.z)));
        const z1=Math.min(side-1,Math.floor(Math.max(p.z,q.z,r.z)));
        for(let z=z0;z<=z1;z++)for(let x=x0;x<=x1;x++){
          const u=((x-p.x)*vz-(z-p.z)*vx)/det, w=(ux*(z-p.z)-uz*(x-p.x))/det;
          if(u<0||w<0||u+w>1)continue;
          const index=z*side+x;
          depth[index]=Math.max(depth[index],p.y+u*(q.y-p.y)+w*(r.y-p.y));
        }
      }
      function shade(k){
        const x=Math.round(receiver[k]),z=Math.round(receiver[k+2]);
        if(x<1||x>=side-1||z<1||z>=side-1)return 1;
        const y=receiver[k+1]+.008;
        let blocked=0;
        for(let j=z-1;j<=z+1;j++)for(let i=x-1;i<=x+1;i++){
          if(depth[j*side+i]>y)blocked++;
        }
        return 1-blocked*.074;
      }
      const colours=bedrockColor.array, original=colours.slice();
      const states=[];
      for(let stage=0;stage<=clastMeshes.length;stage++){
        depth.fill(-1);
        for(let id=0;id<clastMeshes.length;id++){
          const stone=clastMeshes[id], pos=stone.geometry.attributes.position;
          const transform=clasts[id].matrix.clone().multiply(stone.matrix);
          const {corners,edits}=cuts[id];
          let next=0;
          function vertex(point,i){
            point.fromBufferAttribute(pos,i);
            if(id<stage && corners[next]===i)point.y+=edits[(next++)*14+1];
            return project(point.applyMatrix4(transform));
          }
          for(let k=0;k<pos.count;k+=3)raster(vertex(a,k),vertex(b,k+1),vertex(c,k+2));
        }
        const tint=original.slice();
        for(let k=0;k<tint.length;k+=3){
          const f=shade(k);
          tint[k]*=f;tint[k+1]*=f;tint[k+2]*=f;
        }
        states.push(tint);
      }
      colours.set(states[0]);
      const changes=[];
      for(let stage=0;stage<clastMeshes.length;stage++){
        const before=states[stage],after=states[stage+1],indices=[],light=[];
        for(let k=0;k<before.length;k+=3){
          if(before[k]===after[k])continue;
          indices.push(k);
          for(let j=k;j<k+3;j++)light.push(before[j],after[j]-before[j]);
        }
        changes.push({indices:new Uint16Array(indices),light:new Float32Array(light)});
      }
      return changes;
    }
    const ledgeChanges=ledgeShadows();
    const debrisGeo = pebbleGeo;
    const debris = new T.InstancedMesh(debrisGeo, pebbleMat, 30);
    // The first render sees zero pieces. An empty cached sphere can hide
    // all later cuts. Bound every arc relative to the ledge, including spin.
    debris.boundingSphere=new T.Sphere(new T.Vector3(0,.48,0),1.65);
    const debrisTransform = new T.Object3D();
    const debrisTargetX = new Float32Array(30), debrisTargetY = new Float32Array(30), debrisTargetZ = new Float32Array(30);
    const debrisTargetRx = new Float32Array(30), debrisTargetRy = new Float32Array(30), debrisTargetRz = new Float32Array(30);
    const debrisScaleX = new Float32Array(30), debrisScaleY = new Float32Array(30), debrisScaleZ = new Float32Array(30);
    const debrisStartX = new Float32Array(30), debrisStartY = new Float32Array(30), debrisStartZ = new Float32Array(30);
    const debrisFlightTime = new Float32Array(30), debrisSpin = new Float32Array(30);
    for (let i = 0; i < clastLayout.length; i++) {
      const p = clastLayout[i];
      for (let j = 0; j < 10; j++) {
        const angle = j * 2.399 + i * 1.37;
        const radiusX = p[2] * 0.92 + 0.05 + (j % 3) * 0.02;
        const radiusZ = p[4] * 0.92 + 0.05 + ((j + 1) % 3) * 0.02;
        const size = 0.132 + (j % 3) * 0.048;
        const targetX = p[0] + Math.cos(angle) * radiusX;
        const targetZ = p[1] + Math.sin(angle) * radiusZ;
        const targetY = shelfHeight(targetX,targetZ) + size*.081;
        debrisTransform.position.set(targetX, targetY, targetZ);
        debrisTransform.rotation.set(0.35 + j * 0.21, angle, 0.2 - j * 0.12);
        debrisTransform.scale.set(size * 1.25, size * 0.72, size);
        const index = i * 10 + j;
        debrisTargetX[index] = debrisTransform.position.x;
        debrisTargetY[index] = debrisTransform.position.y;
        debrisTargetZ[index] = debrisTransform.position.z;
        debrisTargetRx[index] = debrisTransform.rotation.x;
        debrisTargetRy[index] = debrisTransform.rotation.y;
        debrisTargetRz[index] = debrisTransform.rotation.z;
        debrisScaleX[index] = size * 1.25;
        debrisScaleY[index] = size * 0.72;
        debrisScaleZ[index] = size;
        debrisStartX[index] = p[0] + Math.cos(angle) * (p[2] * 0.46 + 0.025);
        debrisStartY[index] = 0.174 + p[3] * 0.77 + 0.035 + (j % 2) * 0.025;
        debrisStartZ[index] = p[1] + Math.sin(angle) * (p[4] * 0.46 + 0.025);
        debrisFlightTime[index] = (0.55 + (j % 4) * 0.026) * flightScale;
        settleSeconds=Math.max(settleSeconds,debrisFlightTime[index]);
        debrisSpin[index] = (j % 3 - 1) * (4.2 + (j % 2) * 2.1);
        debrisTransform.updateMatrix();
        debris.setMatrixAt(index, debrisTransform.matrix);
        if (debris.setColorAt) debris.setColorAt(i * 10 + j, new T.Color(j % 3 === 0 ? 0xe8be9e : 0xfff7ec));
      }
    }
    debris.count = 0;
    debris.instanceMatrix.needsUpdate = true;
    if (debris.instanceColor) debris.instanceColor.needsUpdate = true;
    depositRoot.add(debris);
    const fractureAge = new Float64Array(clastLayout.length);
    fractureAge.fill(-1);
    let visualMined = mined;
    function putDebrisPiece(clastIndex, pieceIndex, progress) {
      const index = clastIndex * 10 + pieceIndex;
      const startX = debrisStartX[index];
      const startY = debrisStartY[index];
      const startZ = debrisStartZ[index];
      const ease = progress * progress * (3 - 2 * progress);
      const flight = debrisFlightTime[index];
      const elapsed = progress * flight;
      const launchY = (debrisTargetY[index] - startY + 0.5 * gravity * flight * flight) / flight;
      debrisTransform.position.set(
        startX + (debrisTargetX[index] - startX) * progress,
        startY + launchY * elapsed - 0.5 * gravity * elapsed * elapsed,
        startZ + (debrisTargetZ[index] - startZ) * progress);
      const spin = debrisSpin[index] * (elapsed - flight) / flightScale;
      debrisTransform.rotation.set(
        debrisTargetRx[index] + spin,
        debrisTargetRy[index] + spin * 0.73,
        debrisTargetRz[index] - spin * 0.48);
      const scale = 0.62 + ease * 0.38;
      debrisTransform.scale.set(debrisScaleX[index] * scale, debrisScaleY[index] * scale, debrisScaleZ[index] * scale);
      debrisTransform.updateMatrix();
      debris.setMatrixAt(index, debrisTransform.matrix);
    }
    function cutSurface(index,t) {
      const {position,normal,color}=clastMeshes[index].geometry.attributes;
      const {corners,edits}=cuts[index];
      for (let j=0, k=0;j<corners.length;j++,k+=14) {
        const v=corners[j];
        position.setY(v,edits[k]+t*edits[k+1]);
        normal.setXYZ(v,edits[k+2]+t*edits[k+5],edits[k+3]+t*edits[k+6],edits[k+4]+t*edits[k+7]);
        color.setXYZ(v,edits[k+8]+t*edits[k+11],edits[k+9]+t*edits[k+12],edits[k+10]+t*edits[k+13]);
      }
      position.needsUpdate=normal.needsUpdate=color.needsUpdate=true;
      // Saved and live cuts take the same path, including the last frame.
      const {indices,light}=ledgeChanges[index];
      for(let i=0,j=0;i<indices.length;i++){
        const k=indices[i];
        for(let lane=0;lane<3;lane++,j+=2)bedrockColor.array[k+lane]=light[j]+t*light[j+1];
      }
      if(indices.length)bedrockColor.needsUpdate=true;
    }
    function placeWorkedRemnant(index, animate) {
      const stone = clastMeshes[index];
      const item = clasts[index];
      const worked = workedFaces[index];
      if (stone.parent !== worked) {
        item.remove(stone);
        worked.add(stone);
      }
      // Keep the uncut base planted at its original height. Only the
      // fractured vertices move, both in a live cut and on a restored save.
      clastSeams[index][0].visible = clastSeams[index][1].visible = false;
      if(!animate)cutSurface(index,1);
      fractureAge[index] = animate ? 0 : -1;
      if (animate) for (let j = 0; j < 10; j++) putDebrisPiece(index, j, 0);
      else for (let j = 0; j < 10; j++) putDebrisPiece(index, j, 1);
    }
    function updateDepositBreakup(dt) {
      let movedPieces = false;
      for (let i = 0; i < visualMined; i++) {
        const age = fractureAge[i];
        if (age < 0) continue;
        const nextAge = Math.min(settleSeconds, age + dt);
        // The rock stops changing while the last chips are still moving.
        if (age < breakSeconds) {
          const progress = Math.min(1, nextAge / breakSeconds);
          cutSurface(i,progress * progress * (3 - 2 * progress));
        }
        for (let j = 0; j < 10; j++) {
          const flight=debrisFlightTime[i*10+j];
          if(age>=flight)continue;
          putDebrisPiece(i,j,Math.min(1,nextAge/flight));
          movedPieces=true;
        }
        if (nextAge >= settleSeconds) {
          fractureAge[i] = -1;
        } else fractureAge[i] = nextAge;
      }
      if (movedPieces) debris.instanceMatrix.needsUpdate = true;
    }
    const scanRing = mesh(depositRoot, geometry(new T.RingGeometry(0.66, 0.69, 24)), material(new T.MeshBasicMaterial({ color: 0xb2a6ca, transparent: true, opacity: 0, side: T.DoubleSide, depthWrite: false })), 0, 0, 0);
    // Keep the ground cue small and place it around the current unmined clast.
    scanRing.rotation.x = -Math.PI / 2;
    const marker = group(depositRoot, 0, 0, 0);
    const markerStem = mesh(marker, geometry(new T.CylinderGeometry(0.007, 0.007, 0.22, 6)), material(new T.MeshBasicMaterial({ color: 0xe1dbea, transparent: true, opacity: 0, depthWrite: false, toneMapped: false })), 0, 0.11, 0);
    const markerOrb = mesh(marker, geometry(new T.OctahedronGeometry(0.085, 0)), material(new T.MeshBasicMaterial({ color: 0xdac9f5, transparent: true, opacity: 0, depthWrite: false, toneMapped: false })), 0, 0.27, 0);
    markerOrb.rotation.y = 0.3;

    function placeDepositGuide() {
      const p = clastLayout[Math.min(clastLayout.length - 1, Math.max(0, Math.floor(mined)))];
      scanRing.position.set(p[0], 0, p[1]);
      marker.position.set(p[0], 0.174 + p[3] + 0.04, p[1]);
      const vertices = scanRing.geometry.attributes.position;
      for (let i = 0; i < vertices.count; i++) {
        const x = deposit.x + p[0] + vertices.getX(i);
        const z = deposit.z + p[1] - vertices.getY(i);
        vertices.setZ(i, meshHeight(x, z) - depositRoot.position.y + 0.010);
      }
      vertices.needsUpdate = true;
    }

    function updateDepositVisual() {
      for (let i = 0; i < clasts.length; i++) {
        const isMined = i < mined;
        const newlyMined = isMined && i >= visualMined;
        clasts[i].visible = !isMined;
        workedFaces[i].visible = isMined;
        if (isMined && (newlyMined || clastMeshes[i].parent !== workedFaces[i])) {
          placeWorkedRemnant(i, newlyMined);
        }
      }
      visualMined = mined;
      debris.count = mined * 10;
      debris.visible = debris.count > 0;
      debris.instanceMatrix.needsUpdate = true;
      placeDepositGuide();
      const guideAvailable = scanned && mined < deposit.total;
      scanRing.material.opacity = guideAvailable ? 0.28 : 0;
      markerStem.material.opacity = guideAvailable ? 0.94 : 0;
      markerOrb.material.opacity = guideAvailable ? 0.98 : 0;
    }
    updateDepositVisual();

    // Original EVA pressure suit, rebuilt with soft pressure layers and integrated hardware.
    if(split)yield;
    const avatar = group(scene);
    const avatarShadow = mesh(scene,planeGeo,palette.shadow);
    avatarShadow.position.y = 0.04;

    // A tileable ripstop weave, top-stitched panel joins and settled dust.
    // This one map stays shared by the existing cloth meshes.
    const fabricCanvas = document.createElement('canvas');
    fabricCanvas.width = 256;
    fabricCanvas.height = 256;
    const fabricContext = fabricCanvas.getContext('2d');
    const fabricWidth = fabricCanvas.width;
    const fabricHeight = fabricCanvas.height;
    const fabricPixels = fabricContext.createImageData(fabricWidth, fabricHeight);
    const fabricData = fabricPixels.data;
    const fabricRandom = seeded(91207);
    const fabricTau = Math.PI * 2;
    const fabricU = [];
    const fabricV = [];
    for (let x = 0; x < fabricWidth; x++) {
      const u = x / (fabricWidth - 1);
      const foldA = Math.sin(fabricTau * (2 * u + 0.08));
      const foldB = Math.cos(fabricTau * (3 * u - 0.13));
      fabricU.push({
        warp: Math.cos(fabricTau * 64 * u),
        cloudA: Math.sin(fabricTau * (2 * u + 0.17)),
        cloudB: Math.sin(fabricTau * (5 * u - 0.11)),
        weaveCos: Math.cos(fabricTau * 32 * u),
        weaveSin: Math.sin(fabricTau * 32 * u),
        drift: 0.035 * foldA + 0.018 * foldB,
        strain: 1.45 * foldA + 0.78 * foldB,
        hashX: x === fabricWidth - 1 ? 0 : x
      });
    }
    for (let y = 0; y < fabricHeight; y++) {
      const v = y / (fabricHeight - 1);
      fabricV.push({
        weft: Math.cos(fabricTau * 64 * v),
        cloudA: Math.cos(fabricTau * (3 * v + 0.31)),
        cloudB: Math.sin(fabricTau * (2 * v + 0.23)),
        weaveCos: Math.cos(fabricTau * 32 * v),
        weaveSin: Math.sin(fabricTau * 32 * v),
        drape: Math.pow(Math.max(0, 1 - Math.pow((v - 0.48) / 0.23, 2)), 2),
        waistFold: Math.pow(Math.max(0, 1 - Math.pow((v - 0.37) / 0.07, 2)), 2),
        ribFold: Math.pow(Math.max(0, 1 - Math.pow((v - 0.535) / 0.085, 2)), 2),
        dust: Math.max(0, (v - 0.57) / 0.43),
        hashY: y === fabricHeight - 1 ? 0 : y
      });
    }
    // A thread has the same profile along its full length.
    for(const thread of fabricU)thread.crown=Math.pow(Math.max(0,thread.warp),2.2);
    for(const thread of fabricV)thread.crown=Math.pow(Math.max(0,thread.weft),2.2);
    // Periodic thread tones meet cleanly at the cylindrical UV seam.
    for (let y = 0; y < fabricHeight; y++) {
      if(split&&y===fabricHeight/2)yield;
      const vertical = fabricV[y], v = y / (fabricHeight - 1);
      for (let x = 0; x < fabricWidth; x++) {
        const horizontal = fabricU[x];
        let hash = Math.imul(horizontal.hashX + 1, 374761393) ^ Math.imul(vertical.hashY + 1, 668265263);
        hash = Math.imul(hash ^ (hash >>> 13), 1274126177);
        hash ^= hash >>> 16;
        const grain = (((hash >>> 8) & 65535) / 32767.5 - 1) * 1.2;
        const cloud = 2.05 * horizontal.cloudA * vertical.cloudA
          + 1.22 * horizontal.cloudB * vertical.cloudB;
        const overUnder = horizontal.weaveCos * vertical.weaveCos - horizontal.weaveSin * vertical.weaveSin;
        // Rounded warp and weft crowns keep the fine relief textile-like.
        // Their overlap adds small thread crossings without a printed grid.
        const warpCrown = horizontal.crown;
        const weftCrown = vertical.crown;
        const crossing = warpCrown * weftCrown;
        const brokenFiber = 0.34 * horizontal.weaveSin * vertical.weaveCos
          + 0.22 * horizontal.weaveCos * vertical.weaveSin;
        const weave = 0.32 * horizontal.warp + 0.24 * vertical.weft + 0.08 * overUnder
          + 0.12 * warpCrown + 0.10 * weftCrown + 0.06 * crossing + 0.12 * brokenFiber;
        const dust = vertical.dust * (0.5 + (hash & 65535) / 65535 * 1.4);
        // Large, low-contrast strain folds arc across the torso panels. Their
        // centres drift around the body so they read as tension, not stripes.
        const foldDrift = horizontal.drift;
        const waistDistance = (v - (0.37 + foldDrift)) / 0.055;
        const ribDistance = (v - (0.535 - foldDrift * 0.62)) / 0.072;
        const waistCore = Math.max(0, 1 - waistDistance * waistDistance);
        const ribCore = Math.max(0, 1 - ribDistance * ribDistance);
        const waistCrease = waistCore * waistCore;
        const ribCrease = ribCore * ribCore;
        const folds = vertical.drape * horizontal.strain
          + (7.6 * waistDistance - 5.8) * waistCrease + 1.15 * vertical.waistFold
          - (5.8 * ribDistance + 4.2) * ribCrease + 0.85 * vertical.ribFold;
        // The same yarn crosses the folds. Dye and dust vary along its length.
        const slub = ((hash & 1023)/1023-.5)*horizontal.warp;
        const tone = cloud*2.3 + grain*9.6 + weave*14.8 + folds*1.75 - dust*2.6 + slub*9.4;
        const index = (y * fabricWidth + x) * 4;
        fabricData[index] = Math.max(0, Math.min(255, 220 + tone));
        fabricData[index + 1] = Math.max(0, Math.min(255, 220 + tone));
        fabricData[index + 2] = Math.max(0, Math.min(255, 214 + tone * 0.94));
        fabricData[index + 3] = 255;
      }
    }
    fabricContext.putImageData(fabricPixels, 0, 0);

    // Low-profile joins follow the lathe and cylinder vertical UVs. Dark
    // seam troughs, raised edges and double needle rows define each panel.
    fabricContext.save();
    fabricContext.lineCap = 'round';
    function fabricSeamRail(x1, y1, x2, y2, curveX) {
      function railX(t, offset) {
        const swell = Math.sin(Math.PI * t);
        return x1 + (x2 - x1) * t + curveX * 0.72 * swell
          + 0.85 * Math.sin(t * Math.PI * 2 + curveX * 0.13) * swell + offset;
      }
      function strokeRail(offset, color, width) {
        fabricContext.strokeStyle = color;
        fabricContext.lineWidth = width;
        fabricContext.beginPath();
        for (let step = 0; step <= 20; step++) {
          const t = step / 20;
          const px = railX(t, offset), py = y1 + (y2 - y1) * t;
          if (!step) fabricContext.moveTo(px, py);
          else fabricContext.lineTo(px, py);
        }
        fabricContext.stroke();
      }
      // A shallow trough, soft turn-under and two low-contrast tension edges
      // make the panel join read as compressed cloth after texture filtering.
      strokeRail(0, 'rgba(57,54,48,.25)', 0.98);
      strokeRail(-0.72, 'rgba(255,255,255,.27)', 0.52);
      strokeRail(-2.15, 'rgba(255,252,241,.11)', 0.55);
      strokeRail(2.15, 'rgba(78,72,62,.10)', 0.58);
      let stitchIndex = 0;
      for (let y = y1 + 5; y < y2 - 3; y += 7.1 + 0.7 * (0.5 + 0.5 * Math.sin(stitchIndex * 1.91 + curveX))) {
        const t = (y - y1) / (y2 - y1);
        const stitchY = y + Math.sin(y * 0.19 + curveX) * 0.42;
        const stitchAlpha = 0.26 + 0.06 * (0.5 + 0.5 * Math.cos(stitchIndex * 1.37 + curveX));
        // Paired needle rows follow the curved join. Small highlights sit
        // above the darker thread and preserve the ivory cloth value.
        for (let offset = -1.72; offset <= 1.72; offset += 3.44) {
          const sx = railX(t, offset);
          const lean = 0.12 * Math.sin(stitchIndex * 1.61 + offset);
          fabricContext.strokeStyle = 'rgba(86,79,68,' + stitchAlpha.toFixed(3) + ')';
          fabricContext.lineWidth = 0.56;
          fabricContext.beginPath();
          fabricContext.moveTo(sx - 0.62 + lean, stitchY - 0.42);
          fabricContext.lineTo(sx + 0.62 + lean, stitchY + 0.32);
          fabricContext.stroke();
          fabricContext.strokeStyle = 'rgba(255,250,235,.28)';
          fabricContext.lineWidth = 0.42;
          fabricContext.beginPath();
          fabricContext.moveTo(sx - 0.42 + lean, stitchY - 0.58);
          fabricContext.lineTo(sx + 0.46 + lean, stitchY - 0.12);
          fabricContext.stroke();
        }
        stitchIndex++;
      }
    }
    fabricSeamRail(91, 35, 88, 178, 5);
    fabricSeamRail(165, 35, 168, 178, -5);
    // Continue the paired panel seams through the lower cloth panels.
    fabricSeamRail(91, 184, 90, 246, 4);
    fabricSeamRail(165, 184, 166, 246, -4);

    function fabricCircumferentialJoin(top) {
      const band = fabricContext.createLinearGradient(0, top - 4, 0, top + 8);
      band.addColorStop(0, 'rgba(91,84,75,0)');
      band.addColorStop(0.28, 'rgba(91,84,75,.11)');
      band.addColorStop(0.53, 'rgba(240,237,228,.08)');
      band.addColorStop(0.82, 'rgba(91,84,75,.12)');
      band.addColorStop(1, 'rgba(91,84,75,0)');
      fabricContext.fillStyle = band;
      fabricContext.fillRect(0, top - 4, fabricWidth, 12);
      function joinWave(x) {
        const around = fabricTau * x / fabricWidth;
        return 0.56 * Math.sin(around * 2 + top * 0.017) + 0.24 * Math.sin(around * 5 - top * 0.013);
      }
      for (const edgeY of [top - 1.2, top + 5.2]) {
        fabricContext.strokeStyle = 'rgba(65,63,58,.23)';
        fabricContext.lineWidth = 0.82;
        fabricContext.beginPath();
        for (let x = 0; x <= fabricWidth; x += 8) {
          if (!x) fabricContext.moveTo(x, edgeY + joinWave(x));
          else fabricContext.lineTo(x, edgeY + joinWave(x));
        }
        fabricContext.stroke();
        fabricContext.strokeStyle = 'rgba(255,255,255,.26)';
        fabricContext.lineWidth = 0.55;
        fabricContext.beginPath();
        for (let x = 0; x <= fabricWidth; x += 8) {
          if (!x) fabricContext.moveTo(x, edgeY - 1.35 + joinWave(x));
          else fabricContext.lineTo(x, edgeY - 1.35 + joinWave(x));
        }
        fabricContext.stroke();
      }
      let stitch = 0;
      for (let x = 4; x < fabricWidth; x += 7.1 + 1.1 * (0.5 + 0.5 * Math.sin(stitch * 1.73 + top))) {
        const stagger = (stitch % 2) * 0.4 + joinWave(x) * 0.28;
        fabricContext.strokeStyle = 'rgba(55,54,49,' + (0.22 + 0.07 * (0.5 + 0.5 * Math.sin(stitch * 2.1))).toFixed(3) + ')';
        fabricContext.lineWidth = 0.58 + 0.14 * (0.5 + 0.5 * Math.cos(stitch * 1.4));
        fabricContext.beginPath();
        fabricContext.moveTo(x, top + 0.5 + stagger);
        fabricContext.lineTo(x + 2.2 + 0.7 * Math.sin(stitch * 1.2), top + 1.05 + stagger);
        fabricContext.stroke();
        stitch++;
      }
    }
    // The two joins sit at the torso waist and lower-rib UV heights.
    fabricCircumferentialJoin(74);
    fabricCircumferentialJoin(169);
    // A quiet binding line finishes the lower sleeve and trouser panels.
    fabricCircumferentialJoin(228);

    // Fine dust gathers on lower fabric, with a few worn fibers near the hem.
    for (let i = 0; i < 104; i++) {
      const x = fabricRandom() * fabricWidth;
      const y = 174 + fabricRandom() * 80;
      const radius = 0.55 + fabricRandom() * 1.05;
      const alpha = 0.13 + fabricRandom() * 0.15;
      fabricContext.fillStyle = 'rgba(125,91,67,' + alpha.toFixed(3) + ')';
      fabricContext.beginPath();
      fabricContext.ellipse(x, y, radius * 2.15, radius * 0.42, (fabricRandom() - 0.5) * 0.42, 0, Math.PI * 2);
      fabricContext.fill();
    }
    for (let i = 0; i < 18; i++) {
      const x = fabricRandom() * fabricWidth;
      const y = 224 + fabricRandom() * 30;
      fabricContext.strokeStyle = i % 3 ? 'rgba(104,73,51,.31)' : 'rgba(244,239,225,.38)';
      fabricContext.lineWidth = 0.65 + fabricRandom() * 0.55;
      fabricContext.beginPath();
      fabricContext.moveTo(x, y);
      fabricContext.lineTo(x + (fabricRandom() - 0.5) * 14, y + (fabricRandom() - 0.5) * 2.6);
      fabricContext.stroke();
    }
    fabricContext.restore();
    const suitFabricMap = texture(new T.CanvasTexture(fabricCanvas));
    suitFabricMap.wrapS = T.RepeatWrapping;
    suitFabricMap.wrapT = T.RepeatWrapping;
    // One map pass keeps the weave broad enough to read at astronaut scale.
    suitFabricMap.repeat.set(1, 1);
    if (T.SRGBColorSpace) suitFabricMap.colorSpace = T.SRGBColorSpace;
    suitFabricMap.needsUpdate = true;

    if(split)yield;
    // Bake the distant ridge and the same sun as the sky dome into the
    // visor's small reflection map. The origin stays at the landing site.
    const reflectionCanvas = document.createElement('canvas');
    reflectionCanvas.width = 256;
    reflectionCanvas.height = 128;
    // NASA/JPL-Caltech PIA23241, Curiosity Navcam, sol 2405. read-navcam.cjs
    // extracts local log-brightness in the first frame. The position, daylight
    // colours and ice contrast are simulated. This is not a weather forecast.
    const navcam=atob('MzMzMzMzMzMzMzMzMzMzMzMzQzNDREREREREREREREQzMzMjIiIyMjIjMiMiMiMjIiMiMzMzMzMzIjMzMzMzMzMzMzMzMzMzMzMzM0NEMzM0MzMzM0NERERERERENEQ0RERERDREREREQ0RERERDRERERERERERERERENERENDMzMzMzMyMzMzMzMzMzMzMzMzNDMzNDNERERERERERERDMzMzMyMzMiMzMzMzMyMjMiIiIzIzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzM0MzMzNDMzM0RDNDNDM0QzNEREM0RENERERENEREREREREREREREREREREREREREQ0MzMzIzMzIzMzMzMzMzMzMzMzMzNEM0REREREREREREQ0MzMzMzMzIyMzMzMzMzMyMyMzMjMzMzMzMzMzMzMzMzMzMzMzMzMzMzNDMzMzMzMzMzMzNDMzQzMzM0MzQzM0M0NENDNDRENDM0REREREREREREREREREREREREQ0RDMzMzMzMzMzMzMzMzMzMzMzMzMzREQ0RERERERERERERDREMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzM0M0MzMzM0NEQ0Q0M0Q0Q0RERERERERERERERERERERERERERDRENDMzMzMzMyMzMjMzMzMzMzMzMzNEREREREREREREREREREQ0MzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzNDMzMzNEMzNERERERDNERDRERERERERERERERERERERERERENEQzMzMzMzMjIzIiIjMzMzMzMzMzM0REREREREREREREREREREQ0MzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzM0MzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzQzMzQzRDREREREREQ0RERERERERERERERERERERERERERERERDMzMzMzMzMjIjIiMzMzMzMzMzMzNERERERERERERFRVREREREREMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzNDMzMzMzMzMzMzMzMzMzMzMzMzNDMzM0Q0M0NEQzNDRDNDRDREREREREREREREREREREQ0RERERERERERERERENDMzMzMzMyIiIiIzMzMzMzMzM0M0RERERERERFVFRFREREREREQzNDMzMzMzMzMzMzMzMzMzMzMzMzMzMzQzNDMzMzQzMzMzMzMzNDMzRDMzMzMzMzMzRDRENEREMzNDM0RERERERERERERERERERERENDREREREREREREREQ0REMzMzMyMiIiIiMzMzMzMzMzNDQ0RERERERERVVVVVVUVFREREREREMzRDRDREM0QzMzMzM0MzMzMzMzMzMzM0M0RENDMzMzMzNEM0M0MzMzMzMzQzQ0NERDM0REQzMzMzRERDRERERERERERERERERERERDRERERERERERERDRDQzMzMzIyIiIiIzMzMzMzMzM0NERERERERERFVVVVVVRUVEREREREREREREREREREM0Q0RERENERERERERERDRDREREREQ0REM0MzM0MzQzMzNDMzNDMzNEM0Q0RERDRENDREQ0RERERERERERERERERERERERERERERERERERENDMzMzMjIiMiIjMzMzMzMzMzRERERERERFRVVVVVVVVVRUREREREREREREREREREREREREREREREREREREREREREREREREREREQ0QzRDRDMzM0NDMzMzQ0REM0RERENERERERERERERERERERERERERERERENENERERERDRENDQzMzMzMzMiMiIjMjMzMzMzMzNDREREREREVVVVVVVVVVVFRERERERERERERERERERERERERERERERERERERERERERERERERERERERENEREQzRDQ0RDRDRDRERDRDREQzRDRENEREREREREREREREREREREREREREREREREREQ0NDMzMzMjMiIiIiIyMzMzMzMzRERERERERERVVVVVVVVVVUVERERERERERERERERERERERERERERERERERERERERERERERERERERERERERERERERDRERERERERERERENDRENEQ0RERERERDRERERERERERERERERERERERERERDMzMzMzMyMiIiIiIjIzMjMzMzNDRERERERURFVVVVVVVVVVVVVFREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREM0RERERERDRERERENEREREREREREREREREQzREREREREMzQzMzMzIyIiIiIyMjMyMzMzM0M0REREREREVVVVVVVVVVVVVVVEREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREQ0RERERERERERERERERERERERERERERERERDNEM0RDRDMzNDMzMzMiIiIiIiIiIjMzMzMzM0RERERERFVVVVVVVWVVVVVVVUREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREQzRDMzQ0RDMzMzMzMzIyIiIiIiIiIyMzMzMzMzQ0REREREVVVVVVVVZWZWVVVVVVVFRURERERERERERERERERERERERERERFREREREREREREREREREREREREREREREREREREREREREREREREREREREQ0RDRERERERERERERERENDNEM0NENDMzMzMzMzMjIiIiIiIiIjIzMzMzMzNEREREVFVVVWVmZmZmZmZmVVVVVVVVRERFRURUVURERERVVVVFVFRVVVRVVVVVVVVEVEVURURERERURUREREREREREREREREREREREREREREREREREREREREREREREREREQ0Q0QzQzM0MzMzMzMzMzMyMiIiIiIiIiMzMzMzMzQ0REREVVVVVVZWZmZmZmZmZmVVVVVVVVVVVVVVVVVUVVVVVVVVVVVVVVVVVVVVVVVVVVVVVFVFVVVVVURFRFRERERERERERERERERERERERERERERERERERERERERERERERERDQzNDMzMzMzMzMzMzMzIyIiIiIiIiIzMzMzMzNERERUVVVVVWZmZmZmZmZmZmZWVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVREVERERERERERERERERERERERERERERERERERERERERERERERERERENDNDM0MzMzMzMzMzMzMjIiIiIiIiIjIzMzMzM0RERERUVVVVVWZmZmZmZ2ZmZmZmVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVRVVVVVRURVRERFRERERERERERERERERERERERERERERERERERERERERERERERDM0MzMzMzMzMzMzMzMyMiIiIiIiIiMjIzMzNDRERERERVVVVlZmZmZ2Z3ZmZmZmZmVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVEVUVVVVVFVVRVRVVFRFREREREREREREREREREREREREREREREREREREREREREQzM0REMzMzMzMzMzMjIyIiIiIiIiIiMzMzMzNEREREVVVVVWZmZmZmdmdmZmZmZlVVVVVVVVRVVVVVVVVFVVVVVVVVVVVVVVVVVVVVVVVVVVVUVVVFVVRVVUREVFVEVUREVUREREREREREREREREREREREREREREREREREREREQzMzRDQzMzMzMzMzMyMiIiIiIiIiIiIzMzMzQ0RERERVVVVVZmZmZmZmZmZmZmZWVVVVVVVVVVVVVVVVVUVVVVVVVVVVVVVVVVVUVVVVRVRFRURUVURUVFVVVVVFRFRVREREREREREREREREREREREREREREREREREREREREREQzNDMzMzMzMzMzMzMzMyIiIiIiIiIiMjMzMzNEREREVFVVVVVmZmZmZmZmZmZmVVVVVVVVVVVVVVVVVVVVRVVEVVVVRVVVVURUVURERFRFVURFRFVERVRUVVVEVEVEVVVFREREREREREREREREREREREREREREREREREREREREQ0RERERDM0QzRDQzMzMzMyMjIyIiIiIzMzMzM0RERERVVVVVVVZmZmZmZmZmZmZVVVVVVVVVVFVEVURFRFVFVURFVUREREREREREREREREREREVEREREVVRUVURERFVVVVVURUREREREREREREREREREREREREREREREREREREREREREREREREREREQzMzMzMyMzIiIyMjMzMzNDRERERFVVVVVVVWZmZmZmZmZmVlVVVVVERERERERFRERERERERERERERERERERERERERERERERERERERERFVVVVVERFRVVURERERERERERERERERERERERERERERERERERERERERERERERERERERERDQzMzMzMzMiMjMzMzMzM0REREREVFVVVVVlZmZmZmZmZmZVVVVFRERERERERERERERERERERERERERERERERERERERERERERERERERERVVVRERUVFVFRERERERERERERERERERERERERERERERERERERERERERERERUREREREREREMzMzMzMzMyMzMzMzNDRERERERERFVVVVVVZVVlZmZmVlVVRERERENENERERERERERENERERDMzQ0QzQ0RDQ0REREREREREREREREREVEVEVUVERERERERERERERERERERERERUVEVERERERERERERERFRFVFVVVVVVVUVEREVERDQzMzMzIzMzMzMzMzMzREREREREVFVVVVVVVVVVVVVVRUQ0RDQzMzMzMzMzMzMzMzMzMzMzMzMzMzMzQ0NEREREREREREREREREREVERERVRVRERERFVERERERERERERFRVVVVVVVVVVVVFVERUVVRVVVVVVVVVVVVVVUVFRERENDMzMzMzMzMzMzMzM0RERERERERERFVUVVVVVVVVVVVFRDMzMzMzMzMzIzMzMzMzMzMzMzIzMzMzMzMzQzMzNERERERERERERERERFREVVVFVVVEREVFREREREREREREVFVVVVVVVVVVRVVVVVVVVVVVVVVVVVVVVVVVVVVFREQ0MzMzMzMzMzMzM0MzREREREREREREREREVVRVVVVFREQ0MzMzMyIyIiMiMiIiIiIiIiIiIiMiMzMzMzMzMzMzM0MzM0RERERERFRERERVVVRURURERERERERERERERERVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVFVUVEREQzMzMzMzMzMzMzM0NEREREREREREREVFVVVVVVVEVERDMzMzMjIiIiIiIiIiIiIiIiIiIiIiIyIzMzMzMzMzMzMzMzM0RDRERERERERERERERERERERERERERERERERERUVEVVVVVVRVVEVVVVVVVVVVVVVVVVVVVVVVVUREREMzMzMzIzMzMzMzNDRERERERERERERFRVVVVVVVVERUREMzMzIzIiIiIiIiIiIiIiIiIiIiIiIiIzMzMzMzMzMzMzMzMzRERERERERERERERERERERERERERERERERERERERURERERFRVRUVUVVVVVVVVVVVVVVVVVVVVRERERDQzMyIjIjMzMzMzMzNERERERERERERVVVVVVVVVVVVVREQ0MzMzMyMiMyIiIiIiIiIiIiIiIiIiIiIzMzMzMzMzMzMzMzQzRERERERERERERERERERERERERERERERERERERERERERERERERERUVVVVVVVVVVVVVUVFREREREQ0MzMjIiIiMiMjMzMzMzNERERERERERFVVVVVVVVVVVVVFREREMzMzMzMzMzMjMzMzMyIyMyIiIiIiMzMzMzMzMzRDM0REREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREQzMzMiIiIiIiIyMzMzMzNERERERFVVVVVVVVVlZmZlVVVFREREMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzNDNERERERERERERERERERERERERERERERERERERERERERERERERERERERERERERERERERERERERERERERERERERDMzMyIiIiIiIiIyMzMzRERERERFVVVVVVVWZmZmZmZmVVVFREQ0M0QzMzMzMzMzMzMzMzMzMzMzMzMzM0NERERERERERERERERERERERERERERERERERERERERERERERERERERERERERERERERERERERERERERERERERERERENEMzMzIiIiIiIiMjMzMzNEREREVFVVVVVWZmZmZmZmZmZWVVVEREQ0QzMzMzMzMzMzMzMzMzMzMzMzM0RERERERERERERERERERERERERERERERERERERERERERERERERERERERERERERERERERERERERERERERERERERERERERDQzMyIiIiIiIiIzMzMzM0REREREVFVVVVVVVmZmZlVlVVVFREREMzMzMzMzMzMzMzNDREREREREREREREREREREREREREVFREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREQzMzMjIiIiIiIiMzMzMzMzQ0REREREREREVUVUVVVVVVVFRDQzMzMzMyIyIjMzM0NERERERERERERERERERERERERUVVVVVUVERERERERERERERERERERERERERERERDNEREREREREREREREREREREREREREREREREREREREQzMzMzMyMiIiIyIjIzMzMzMzMzMzMzMzMzNENERERERERERDQzMzMiIiIiIiIiMzMzREREREREREREREREREREREREVFVVVVVVREREREREREREREREREREREREREREREREREREMzNERDNEREREREREREREREREREREREREREQ0RDMzMzMzMyIiIjIzMzIiMjMzMzMjMjMzMzMzMzMzMzMzMzMzMzMiIiIRERERESEiMjMzRERERERERERERDQzQ0RERERVVVVERERERERERDQzM0M0M0RERERERERERERERERENEQzM0RENERDRERERERERERERERERERERERERDRDMzMzMzMiIiIiMiIzIiIiIiIiIiIiIiIiIiIiIiIjMzMzMzMzIyIhEREREQEREREhIjIzQ0REREREMzMzMzMzM0NERERERERENEQ0MzNDNDQzMzMzMzM0MzQzRERERERERERERERERERERERERERERERVVUVERERERERERERENDMzMzMzMyIiIiIzIyIiIiIiIiIiIiIiEiIiIiIiIiIiIyMzMyIiIhERERERAREREREhIiIyMzMzMzMzMzMzMzMzMzNDQzQzRERENEREREQ0NERDMzMzM0REREREVFVVVVVVRURFRERERERERERERERVVFVVVUREREREREREREQ0MzMzMzMzIiIiIiIiIiIhIiIRERERERERERIiIiIiIjIjMzMzIyIiIhIREREREREREREiIiIyMzMzREREMzMzMzQzMzMzMzRERERERERERERERERERERERFRVVVVlZWZmVlVVVVVFRERERERERERERFREVFVERERERERERUVEREQzMzMzMyMiIiIiEhESERERERERERERESEhIiIiIjMzMzMzMzMzMzMzIzIiIiMiIiIiIiIiMzNDRERVVVVVRFRVRURERERERERUVVVVVlVVVVVVVVVVVVVVZWZmZnZ2d2ZmZlZVVVVEREREREREREREVERERERERERERERVRERERDMzMzMzIiISEhERERERERERERERERERIiIiMzMzM0REREREVFVFRERERERENDMzMzMzMzNEVFVlZnZ3d3ZmdmZmVlVVVVVVVWZmd3d3Z3dmZmZmZmZmZmZ3d3d3d3d3d2ZmVlVVVURERERERERERERURURERERUVFVVRVVEREQzMzMzIyIiEREREREREQERERERERERIiIiMjMzRERVVVVVZmZmZmZVVVZVVVVVVUVEREREVWVmd4iYmZmZmZmIiHh3Z2ZmZnZ3d4iImYiIeHd3Z2ZmZmZmd3d3d3d3d2ZmZmZmZlVVRERENDM0RERERERERERERFRVVVVFRERENDMzMyMiIiIREREBAQAAAAEQERERESIiMjNDRFRVVWZmZnd3d3d3d2d3d2d2ZmZmZmZmZmZ3iJmqqru7u7u7u6qZiYh3d3d3iJiZqZqZmYiId3dmZmZmZmZmZmZmZmZ2d3d3d3dmVkVERDQzMzMzQ0RERERERERERERFREREREQzMzMiIiIiEREBAAAAAAAAABARESEiMjMzRFRVZWZ2d4eIiIiIiJmZiIiIiIiIiHh3d3d3iKm7zN3d7d7dzcy8q5qZiYiIiIiZmZmZmZmIiHd3dmZmVVZVVVVVVVVmdneHiIiId2ZWRURENDMzMzNDREREREREREREREREREREMzMzIyIiIhEREQAAAAAAAAAAERERIjIzRERVZWZ3d4iYmZmZmaqqqqqZmZmZmZmZiYiYmZm63P7////v3t3NzMy7q6qZmYiIiIiIiIiIiHdnZmZmZmVVZVVVVVVVVWZ2d4iIiHdnVlVERDQzMzMzMzNDRERERDRERERDQzQzMzMzMzMiIiIiIhERAAAAAAAAABARISIyM0RVZWZ2h4iZqaqqqrq7u7u7u6uqqqq7u6qqqrq7zO3/////7u7d3d3MzLy7q6qZiIiId3d3d3dnZmZmZmZVVVVVVVVUVVVVZWZ2d3d3ZmZVRUQ0MzMzMzMzMzMzMzNDMzMzMzMzMzMzMzMjMyIiIiISEREAAAAAAAAAESEiM0NUVWZ2d4iZqrq7u7u7y8zc3N3MzMzMzMzMzMzMzN3t7v/+7t3d3czMzMzMu7urmpmIeHd3d2dnZmZmVVVVVVVVVVVVRUREVEVVVVVlZlVVVUREMzMzMzMjMiMzMzMzMzMzMzMzMzMzMzMzMyMyIiIiIhERAQAAAAAAAAARIjJDVGVmdoeYqrvLy8zM3d3d3d3d7u7d7e7u3d3N3d3d3d3e3czMvLu7u7u7zLu7u6qZiYh4d3d3Z2ZmZlZVVVVVVVVVRURERERERERUVFVVVVREREQzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzIyIiIiISEQEBAAAAAAAAEBEiMkNUZXaHmKm6u8vMzNzdzLy7y93u3d3u7t3d3czMzMzMzMyrqpmZmqqqqrq7u7uqmYmIiHd3Z2ZmZmZVVVVVVVVVVUVEREREREREREREVERERERENDMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzIyIiIiIREREBAAAAABARISIyQ1RlZneImJmpqqqqqqqqqqrL3d3d3d3d3d3NzMzMu6uqqpqqmYmImJmZmaqqmpmJiHd3d2dmZlVVVVVURERERFVFRERERERERERERERUREREREREREREMzMzMzMzMzNDRDQzMzMzMzMzMzMzMzMjIiIiIhIRERERAQAAEBESIjIzRERVZWZ3iJiZmZmZmZmZqbq7u7u7y8zNzLuru6uqmpmZmZmIeHeHiIiIiIiIiHh3d2ZmZlZVVVVFVERERERERERERERERERERERFVVVFVEREREREREREREQ0RDREQ0RENEQzMzMzMzMzQzREMzMzIiIiIhIiIhIRERERESIiMjNDRFRlZneIiIiIiIiIiHiImJmZmZmZmZmZmYmIiJiIiHd3d3dnZnZ3d3d3d3d3Z2ZmZlZVVVVVRURERERERERERERERERERERVVVVVVVVVVVVVVERFVEREREREREREREREREREMzM0Q0RDREREMzMzMzMzI0RENCMiIiIiIjIzM0RUVWZ2d3d3d3d3d3d3d3iIiIiIiHd3d4eIeHd3h4h3d2dmZmZmZmd2d3dnZmZmZmZWVVVVREVEREREVVVVVVVVVVVVVVVVVVVVVlZlZmZVVVVVVVVVVVVVVUVERERERERERERERERERERERERENERERFRFVVVFNDMzMzMzM0NERFRVZWZmZnZ3d3dmZnZ3d3eHiHh3d3d3d4h3d4eIiIh3d2dmZmZmZmZmZlZVVVVVVVVVVVREVFRFVVVVVVVVVVZVZWZVZlZmZmZmZmZmZmZmZmZmZmZmZlVVVVVURURERERERERVVFRVVVVVVURERERVZlZWVURENDMzM0NERERUVWVmZmZmZnZ3ZmZmZnZ3h4iIeHh3d4d3iIiIiIiIiHh3ZmZmZlZVVVVVVVVVVVVVVVVVVVVVVVVVVVVVZWZmZmZmZmZmZmZnZnd3d3dnZnZ3d2dmZmZmZmZVVVVVVVVVVVVVVVVlVWZmZWZWVVVVVWZmZndmRURENDNDRFRVVVVmZmZmd2Z3d3dmZmZmZnZ3iHiIiHh3d3d3h4iIiIh3d2dmZlVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVVWVmZmZmZmZmZnZ3d3d3d3d3d3d3d3d3d3d3dndmZ2ZmZmZmZmZmZmZmdnd3d3d3d3d2d3d3iIh4qolnZlVVVURVZWZmZnZ3d3d3d3d3d2dmZmZmZnZ3d4iIiIh3d3d3d3d3d3dmZlZVVVVVVVVmZmZVVVVVVVVVVVVVVVVVVVVVVVVWZmZmZmZ2d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3d3Z3Z3d3d3h4iIiIiIiIiId4eIiKmqqqq7q5mJeHd3d3d3h3h3d4eIh4iIiHd3d2dmZmZmdneHmJmIiIiIiHd3d3d3ZmZmVlZVVWZmZmZmZlVVVVVVVUVEVUVFVVRVVVVVVWVmZmZmd3d3d4iIiHd3d3d3d3d3d3d3d3d3d3d3d3d3d4eIiJmZmZmZmZmIiIiIiJmZqqq7usu8qqqqmZmZmZmZmpmZiIiIiIiIiHh3d3d3d3Z3iJiZmamamZmIeHd3d2dmZmZVVVVlZmZmZmZmVVVFRURERERERERERERERFVVVWVmZmZ3d3d3d3iHh3d3d3d3d3d3d3d3d3d3eHeHiIiIiIiYmaqqqqqqmpmZiIiYmam6qqqqy7yamZl4d4iIiJmqqqqqmYmIiIiIiIh4eHd3h4iZqru7u6qamYh3Z2ZmZlVVVVVVVVVVVVVVVVVFRERENDMzQ0REREREREREVVVVVWVmZmZ2d3d3d3d3d3d3d2dnZmZ2Znd3d3d3h4iIiIiYmZmZqqq6qqqqmZmZmIiYmamqusy7m4hnZmZmdoeZmaq6u6qZiYiIiIiIiIiIiIiIqbrLzLyrmomId2ZWVVVERERERERERERUVUVERDMzMzMzMzMzMzMzMzNEREREVVVVZWZmZmZmd3Z3d2ZmZmZmZmZmZmZmZnd3d3d3d3eIiIiZmZmZqqqqqpmZiIiIiIiZqrvLvKqZeGdWRVV2h5mpqrq7qomIiIiIiIiIiIiIiJi6u8zMu6qJeHdWVUREMzMzMzMzM0NERERERDMzMzMzMyIzMzMzMzMzM0NERERVVVRVVVVVVWZmZmZmZmZmZmZmZmZmZmZmdnd3d3d3d3d3h4iIiJiZmZmJiIh3d3d3h5iIqaqqmol3ZkVERGWHmKqqqqqaiYiIiIiIiHh3d3eHmaq7u7uaiXhnVkVENDMjIiIiIjMzMzMzMzMzMzMiIiIiIiIzMzMzMzMzM0RERERERFRVVVVVVVVVVWVmVVZVVVVVVWVmZmZmdnd3d3d3d3d3d3eHiIiIiIh4d2dmZmZ3h4iZqqqaeGdmVUREVGV3iJmZmYh3Zmd2dmd2ZmZmd3eImZmZmYl3ZlVFRDMzIiIiIiIiIjMzMzMyIiIiIiIiIiIiIjMzMzMzMzMzQ0RERERERERERFRVVVVVVVVVVVVVVVVVVVVVVVVmZmZmZmZ2d3d3Znd3d4iIiHd3ZmZmZneIqbu7q3hnZmZVRERERFVVVVVVZlVVVVVVVVVVVVVlZneHiIh3d2ZVRDQzIiISERERESIiIiIiIiIiIiIiIiIiIiIiMzMzMzMzMzMzM0NERERERERERERUVVVVVVVVVVVVVVVVVVVFVVVVVVVVVVVVVVVlZnd3d3d3d3dmZmZmdoeYuruaZ1ZVZlVERERERDMzM0NEVUVVRURERERERFVVZnZ3Z2ZmVUQ0MyIiERERERERIiIiIiIiIiIiIiIiIiIiIjIzMzMzMzMzMzMzMzMzMzM0RERERERERERERERERERERERERERERERERERERFRFVFVVZmZmdmZmZmZmZmZmdoeYiIhWVWV3VjQzMzMzMzMzM1RVRERUVVVVVVVUVVVmZmZWVUVENDMjIiIRERERISIiIiIiIjIiIyIiIiIiIiMzMzMzMzMzMzMzMzMzMzMzMzNDREREREREREREREQ0MzMzREQzNDRDNDMzREQ0RERERERUVVVVVVVVVVVVVWVmZnd3ZkVVdnd3VkVEVEUzM0NUZUVERERERERUVFVVVVVVVUVERDQzMyMiIiIiIiIiIiIiIiIyMzMzIyIiIiIiIzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzM0MzMzMzMzMzMzMzMzMzMzMzMzMzMzMzM0RERERERERERERERFVVVVVVNENVREREMyMyRDMzQ0RFNDMzMzNDREREREREREREREREMzMzMyMiIiIiIiIiIjIzMzMzMzMzIjIzMjMzMzMzQzNDMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzM0NEREQzIjMiIhIRESEiIjIzMzMiIiIyMzMzMzMzMzNDRENERERERDQzMyMiIiIiIiMzMzMzMzMzMzMzMzMzMzMzMzRDMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMjMzMzMzMzMzMjMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMyMjMzNDMyIiIiISEREAAAARIiIiISIiIiIyMjIzMzMzM0NERFRVRERERDMzMyMzMjMzMzMzMzMzMzMzMzMzMzMzMzMzREQ0MzMzMzMzMzMzMzMzMzMzMzMzMzMjMiMiIiIzMzIzIzMyMzMzMzMzIiIjIiIiMiIzMzMjIiIiIiIiIiIiIjIiIiIiEhERAQAAABAREREhIiIiIjIzMzMzMzNERFRVVVVVRURERDQzMzMzMzMzMzMzMzMzMzMzMzMzMzMzRERENEQzMzMzMzMzMzMzMzMzMzMzMzMzMyIiIiIiIiMiIiMiIiIjMiMiIyIiIiIiIiIiIiIjMiIiIiIiIiIiIiIiIiIREREBAAAAAAAAABERESEiIiIzMzMzM0NERERVVVVVVVVVRERENEMzMzMzMzMzMzMzMzMzMzMzMzMzQ0REREQ0NDNEMzMzMzMzMzMzMzMzMzMzMzMzMyIiIiIjIzIiIiIjIiIiIiIiIiIiIiIiIiIjIjIiIjIiIiIiIiIiIiIRERERAQAAAAAAAAAQEREhIiIiMjMzMzNERERVVVVVVVVVVUREREQzNDMzMzMzQzMzMzMzMzMzMzMzQ0REREREREQzMzMzMzMzMzMzMzMzMzMzMzMzMzMzIjIiIiIzMzMzIyMiMzIiIiIiIiIiIiIiIiMiMjMyMzMjIiIiIiIiIhEREREBAAAAAAAAEBERISIiIiIzMzMzQ0REVFVVVVVVVUVERERERDQ0MzM0MzMzMzMzMzMzMzMzMzMzNERERERERDMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMyIzMzMzMjMzMzIiIiIiIiIiIiIiIiIyIzMzMzMzMzMyMiIiIiEiERERERAAAAAAAQEREhIiIiMjMzMzNERERURURVVVVVRERERERDNDQ0MzMzMzMzMzMzMzMzMzMzREREREREREREMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzIzMiIiIiIiIiIiIzIjMzMzMzMzMzMzMjIiIiIhERERERAQAAABARESEiIiIyMzMzQ0RERERFRFRVVFVFRERENEM0MzQzMzMzMzMzMzMzMzMzMzNEREREREREREQzQzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMyIiIiIiIiIiIiIzMzMzMzMzMzMzMyIiIiIiERERERERAAABERERIiIiIiIzMzNDREREREREVEREREREREQzMzMzNDMzMzMzMzMzMzMzMzM0NENENEREREQzQ0MzMzMzMzM0MzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMyMiMjIjIzMjMzMzMzMzMzMzMzMzMyMiIiIRERERABEAEBEREREiIiIiIjMzMzNERERERERUREREREREQzMzMzMzMzM0MzMzMzMzMzNEREM0QzNEQ0QzMzREQzMzRDMzNEMzRERDMzNEMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzIzIyMzMzMzMzMzMzMzMzMzMzMzMzIiIiIhEREREREQERERERESEiIiIyMzMzM0RERERERERERERERERERDMzMzMzREREM0MzMzM0M0NDQzM0MzNDMzQzNEREMzNEMzNEQzNERDQ0M0M0MzMzMzMzMzMzMzMzMzMzMzMzMzMzMjMzMzMzMzMzMzMzMzMzMzMzMzMzMyMiIiISERERERERERERERERISIiIjMzMzMzREREREREREREVEREREREM0MzQ0RERDRDQzM0MzMzMzMzMzMzNDMzREMzNENEM0NERERDREREREREMzM0M0NENDNDMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzIiIiISEREREREREREREREiIiIiMzMzMzNDRERERERERFVFREREREREREQ0RERENDNDMzQzMzMzMzM0NDM0MzNERDMzNEQzRDRERERERERERDQzMzMzNENEM0MzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMyIiIhIRERERERERERERESIiIiIzMzNDRERERERERFVVVVVFREREREREREQ0RERDMzMzMzMzMzMzM0REMzQzREREQ0M0REREQ0RERERERERERERDREREREQzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzIiIiEhEREREREREREREhIiIiMzMzM0NERERERVVVVVVVVVVEREREREREREQ0REQ0MzMzMzMzMzQzM0RERDREREREREREREREQ0REREREREREREREQ0REQ0MzMzMzMzQzQzMzNDMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzIiIiIiISERERERERERERESIiIjMzMzNEREREVFVVVVVVVVVVVVVERERERERENEREQzQzMzM0NDRDREQ0RERERERERERERERERERDQ0REREREREREREREREREQ0REQ0Q0NDMzMzNENDMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzIiIiIiIREREREREREREhIiIiMzMzQ0RERERUVVVVVVVWVVVVVUVERERERDRERDRDMzQzM0RENERERERERERERERERERERERERERERERERERERERERERERERERENDQ0Q0RDRDNDQ0MzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMiIiIiIhERERERERERESIiIjMzM0NEREREVFVVVVVVZWZmVVVVVURERERENERENDMzNDNERERERERERERERERERERERERERERERERERERERERERERERERERENEM0NDNEREM0NENDQzM0QzMzQzMzMzMzMzNDMzMzMzMzMzMzMzMyIiIiISEREREREREREhIiIiMzNDREREVFVVVVVVZVZlZmZVVVVVREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREREQzQzM0Q0Q0QzMzRDNDQzQ0MzMzQzMzMzMzMzMzMzMzMzMzMzMyMzIiIiIiIRERERERERESIiIjIzM0REREREVFVVVVVVVmZmZmZVVVVURERERERERERERERERERERERERERERERERERERERERERENERERERERERERERERERERERDNDMzNDQzMzMzM0M0NDMzM0MzNDMzMzMzMzMzMzMzMzMzMzMzMzMjIiIiEhERERERERERIiIiMjMzRERERERVVVVVVWVmZmZmZlZVVVVEREREREREREREREREREREREREREREREREREREREREREQ0Q0RERERERERERERERERERDMzMzMzMzMzQzMzRDQzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzIyIiIiIREREREREREREiIiIyMzNDRERERFVVVVVlZmZmZmZmVlVVVUREREREREREREREREREREREREREREREREREREREQ0REREQzRERERDREREREM0M0RDMzMzMzMzMzMzNDMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMjIiIiIhERERERERERESIiIiIzMzNDREREVVVVVWVmZmZmZmZmZlVVRUVERERERERERERERERERERERERERERERERERERERERDMzM0M0REM0NEQ0QzM0NEMzMzNDMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzIyMiIiIiERERERERERERESIiIjIzM0NERERVVVVVZWZmZmZmZmZmVVVVRUREREREREREREREREREREREREREREREREREREREM0QzQzMzNDMzQzQzMzMzQzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzIiIiIiIRERERERERERERISIiMjMzQ0RERFVVVVVlZmZmZmZmZmZWVVVFRERERERERERERERERENEREREREREREREREM0MzMzMzMzMzM0MzQzMzMzMzMzMzMzMzM0MzMzQzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMjIiIiEREREREAERERERERISIiMzNDREREVVVVVWZmZmZ2dmZmZlZVVUREREREREREREQ0REREQ0REQ0RERDREREQ0MzMzMzMzM0MzNDMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMyIiIiISEREBAAAAABERERERIiIyMzNERERVVVVVZmZmZnZ3Z2ZmVVVVRURERERERERERDRENENDRERERENEQ0Q0RDMzMzMzMzMzMzMzMzMzMzNDMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzIzIiIiIiEhERAQAAAAAAABAREREiIjIzM0NERFVVVWVmZmZmdndmZmZVVVVFREREREREREREREQ0REQ0Q0REQzMzNDMzNDMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMjMyIiIiIREQEAAAAAAAAAEBARESEiMjMzQ0REVFVVZWZmZmZ2ZmZmZlVFVEVEREREREREREQ0NENERDMzNERDMzNDMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMyMyIzIiIiIzMjMzMzMzMzMzMzMzMzMzMyMyIiIiEhERAQAAAAAAAAAAEBERIiIyMzM0REREVVVVZmZmZnZmZmZWVVVERERERERERENEREREM0QzMzMzMzMzM0MzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMyIzIyIiIiIiIiIiIiIzMzMzMzMzMzMzMzMzMyIiIiIREREBAAAAAAAAAAAREREiIiIzMzNERERUVVVlZmZmZmZmZlVVRERERERDRDNEM0REQ0QzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzIzIiMiIiIiIiIiIiIiIjIzMzMyMzMzMzMzMyIiIiIiIiISEREBAAAAAAAAABERESIiIjMzMzNDRERUVVVlZmZmZmZWVVVERERERDQ0MzQzM0QzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMiMiIiIiIiIiIiIiIiIiIiIjMzMzMzMzMyMiIiIiIiIiMjMiRSMSAQAAAAAAERERIiIyMzMzM0RERERVVVVWZmZmVVVFRERENDMzMzMzM0MzRDMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzIiMzMyMiIiIiIiIiIiIiIiIiIiIiIiMiMjMzMzMzIiIiIiIiMkN1iHi8eVYjEgEAABERISIiIjIzMzMzMzNERERUVVVmZlVVVUVEREQzMzMzMzMzQ0QzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMjIjIjIzIyIiIiIiIiISEREiIiIiIiIiIiIyMyMzIyMiIiIiIiJDdbn975qIZ1Y0IyIiIiIiIjMzMzMzMzMzM0RERFRUVWVmVVVVRURERDMzMzMzMzM0QzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMiIiIiIiIiIiIiIRERIRESIiIiIiIiIiIiIjMzMjIiIiIiIiIlOn7O7Nd2dVZlZVVVVVRURENDMzMzMzMzMzQ0RERFRVVVVVVVVFREREMzMzNDNDM0QzMzMzMzMzMzMzMzMjMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzIiIiIiIiIiIiIiIiEhEREREREREiIiIiIiIiIiIjIiIiIiIiIiIyZKi7mng0MzJDVHZ3d4d3ZlVFNDMzMzMzMzNDREREVFVVVVVVVUREREQzNDM0MzNERDMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMiIiIiIiIiIiIiIiIREREREREREREhIiIiIiIiIiIiIiIiIiIyM0RUZWZVRCIiIjJDZYd4iHdnVlVENDMzMzMzMzNEREREVVVVVVVVREREREQzM0RENEM0MzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMiIiIiIiIiIiIiIiERERERERERERESEiIiIiIiIiIiIiIiIyM0RERTRDRDQjMyIiMkNld4eHd2dmVUQ0MzMzMzMzM0RERERVVVVVVVVVREREREM0REM0QzQzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzIiIiIiIiIhERERERABAQERERISIiIiMiIiIiIiIiIjIzQ1RVNDMzMzNVRTNDRFVmh4iIeGdWRUQzMyIzMzMzQ0RERFVVVVVVVVVEREREREREM0M0MzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMyIiIiIiIhERERERAAAAAAARESIiIiIyIyMiMyIiIiIiIiIyVGZFNEREVIhnVlZVVWV2h4iIeGdWRTQzMzMzMzMzQ0REVFVVVVVFVURERERERERDRDQzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzM0M0QzRERENEMzMzMyMiIiIiIhEREREQAAAAAAAQESEiMjMzMzMzMyIiIiIiIiIiIjJDVFVmZnaIiJl4Z2ZmZmZ2d4iId2ZVRDQzMzMzMzNERERUVVVVVURERERERDRDQzQzQzNDMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzM0NEREREREREREQzMzMjIiIiEhEREREREAAAAAAAECEzQ0RERDMzMzMzIyIiIiIiIiIiIiIyZIeYiYiHqYl3Z2Z2d3d3d2dmVkVENDMzMzMzMzRERFRVVVRVRUREREREQ0RENDMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzMzNERERERERERERENDMzIiMiIhIREREREQEAAAAAESEyQ1RVVVVEREQ0MzMzIyIiIiIiIiISESFChqqaeHaIiIh4Z3d3ZmZmVlVENDMzIyIyMzMzQ0RERFRVVVRFREREREQzM0M0MzMzMzMzMzMzMzMzMzMzMzMzM0M0MzREM0RDRERERFVEVUVENDMzMyMiIiIiEhEREREBEQABEBEyQ1RlZVVVVVVVRURENDMzMyIiIiIiIiIRERFCdnhnVGVmd3d3d3dmVlVEMzMzIiIiIiIiMzNDRERERFRVRERERERERDQzNDMzMzMzMzMzMzMzMzMzMzMzMzNERERENEREREREVVVVVURERDQzMzMzIiIiIiISEREREQEREREhQ2V3eHdnZmZmZmZWRUREMzMzIyIiIjJDNBIREREiM0NDRFV2d4d3d2dmVUQzMzMiIiIiIiIzM0NERERERERERUREREQ0MzMzMzMzMzMzMzMzMzMzMzMzMzMzNERERERERERUVVVVVVVFRERENDMzMzMiIiIiIiISESERERERIjNkmKqaiHh3d3dnZmZVRUQzMzMzIyIiMjNUNBIRABAhMlRVZXaHiIiIeGdWRUQzMyIiIiIiIjMzQ0RERERURERFRERERDQzMzMzMzMzMzMzMzMzMzMzMzREQ0REREREREREVVVVVVVVVUREREQzMzMzMyMzIiIiIiIiIRERESIzVHa5zMyrmZmIiHdnZlVFRDQzMzMiIiIiIkNEMxIRESJDVFVlZnaHiIiYiHdWRUQ0IyIiIiIyMzNDRERERFRVRFREREREMzMzMzMzMzMzMzMzMzMzM0RDRERENERERERUVVVVVVVVRERERERERDM0MzMzMzMzIyIiIiIRIRIiMkRlh7nd3syrqpmZiHhnVlVERDQzMyMiIiIiIjMzMzMzQ0RmZmZmdoeYmZmZmYhnVkU0MzMzMzMzM0NEREREVFVVRERERDQzMzMzMzMzMzMzMzMzREQzREQ0MzMzRERVVVVVVVVVRURERERERERERERDRDMzMzMjIiIiIiIiIiJDVHaYyu3/3ryrqqqZiHdnVlVFREQzMzMjIiIiIjMzM0NUZWZmZmZ3mJmZmZmIeHdmVUREMzMzMzMzM0RERERERFREREQzMzMzMzMzMzMzMzMzMzNENDMzRDMzM0REVFVVVVVVVURERERERERURERUREREREQ0MzMjMjMzMzMiMkNlh7nc/v/ezLuqqomId2dWVVVEREQ0MzMzMzMzRERERFRVVVVVZXaImImIiHh3ZlZVRUREMzMzMzMzREREREREVERERENEMzMzMzMzQ0QzQ0REREREQzMzNENERFVVVVVVVVVVRURVVVVVVVVVVVVVVUVERERENDMzM0NEVEVEVGWXuu3+7s28u6qaiXhnZlVFRERERDQzMzNEREREVURERFVERERVZoeIiIh4d3dmZlVVVURERDMzM0NERERERERERERENDMzQzNDM0NEREREREREREREQ0NERFRVVURVVVVVVVRVVVVVVVVVVVVVVWVlVVVVVVVFREREVFVmdmdmdpi6zM3Mu7uqqpmId2dmVlVEREREREQzM0RVVVVVVURERA==');
    function cloudValue(i){
      return (navcam.charCodeAt(i>>1)>>(4*(i&1)))&15;
    }
    // Reuse the reflection panorama. RGB stores the view for visor and glass.
    // The unused alpha channel stores a finer vertical profile for the sky.
    const reflectionContext = reflectionCanvas.getContext('2d',{willReadFrequently:true});
    const reflectionSky=reflectionContext.createImageData(256,64);
    const coreSkyTop=[(coreVisual?.skyTop>>16)&255,(coreVisual?.skyTop>>8)&255,coreVisual?.skyTop&255];
    const coreSkyHorizon=[(coreVisual?.skyHorizon>>16)&255,(coreVisual?.skyHorizon>>8)&255,coreVisual?.skyHorizon&255];
    const coreHorizonAngle=coreWorld
      ?-Math.sqrt(Math.max(0,1.65*(1.65+2*radiusMetres)))/Math.max(1,radiusMetres+1.65):0;
    const alongX=new Float32Array(256),alongZ=new Float32Array(256);
    for(let x=0;x<256;x++){
      const az=(x-127.5)*Math.PI/128;
      alongX[x]=Math.cos(az);alongZ[x]=Math.sin(az);
    }
    for(let y=0;y<64;y++){
      const el=(63.5-y)*Math.PI/128,alt=Math.sin(el),span=Math.cos(el);
      const path=Math.exp(-alt*4.35),red=3.2*(1-path)*path;
      const fade=smoothRamp((alt-.025)/.155)*(1-smoothRamp((alt-.44)/.14));
      for(let x=0;x<256;x++){
        const dx=alongX[x]*span,dz=alongZ[x]*span;
        const theta=Math.sqrt(Math.max(0,2-2*(solar.x*dx+solar.y*alt+solar.z*dz)));
        const u=(x*2+139)&255,v=clamp(Math.floor((el*4.32/Math.PI+.12*dx-.04*dz)*128),0,127);
        const ice=(cloudValue(256*v+u)/15-.265)*fade*(.82+.18*dx);
        const scatter=Math.exp(-theta*3.45),halo=Math.exp(-theta*19.);
        const i=(y*256+x)*4,c=reflectionSky.data;
        if(coreWorld){
          const elevation=clamp((alt-coreHorizonAngle)/Math.max(.015,.72-coreHorizonAngle),0,1);
          const blend=elevation*elevation*(3-2*elevation);
          const rim=coreVisual.atmosphere>0
            ?Math.exp(-Math.max(0,alt-coreHorizonAngle)*(4.8/Math.max(.25,coreVisual.atmosphere)))*.17
            :Math.exp(-Math.abs(alt-coreHorizonAngle)*32)*.72;
          const skyMix=coreVisual.atmosphere>0?blend:0;
          c[i]=coreSkyTop[0]*(1-skyMix)+coreSkyHorizon[0]*Math.min(.92,skyMix+rim);
          c[i+1]=coreSkyTop[1]*(1-skyMix)+coreSkyHorizon[1]*Math.min(.92,skyMix+rim);
          c[i+2]=coreSkyTop[2]*(1-skyMix)+coreSkyHorizon[2]*Math.min(.92,skyMix+rim);
          c[i+3]=255;
          continue;
        }
        if(remote){
          c[i]=2+250*halo;c[i+1]=3+246*halo;c[i+2]=6+239*halo;c[i+3]=255;
          continue;
        }
        c[i]=255*(.276+.559*path+.086*red+.225*ice+.195*scatter+.29*halo);
        c[i+1]=255*(.270+.383*path+.032*red+.276*ice+.145*scatter+.245*halo);
        c[i+2]=255*(.294+.232*path+.012*red+.307*ice+.112*scatter+.205*halo);
        c[i+3]=255;
      }
    }
    // A 256 by 128 site panorama supplies the visor, helmet and hull.
    // Bake a low frequency phase match into it once. Jupiter is only
    // 3 to 14 texels wide here, so avoid a JPEG readback and extra sampler.
    if(optics){
      const [distance,bearing,altitude]=joveSite;
      const centreX=128+(bearing-Math.PI/2)*128/Math.PI;
      const centreY=64-altitude*128/Math.PI;
      const span=Math.ceil(optics.angle*128/Math.PI)+2;
      const ratio=66854/71492;
      const limit=Math.tan(optics.angle);
      const light=skyMat.uniforms.jovianLight.value;
      const basis=skyMat.uniforms.jovianBasis.value;
      const ray=new T.Vector3();
      const c=reflectionSky.data;
      for(let y=Math.floor(centreY-span);y<=centreY+span&&y<64;y++){
        const el=(63.5-y)*Math.PI/128;
        for(let x=Math.floor(centreX-span);x<=centreX+span;x++){
          ray.set(alongX[x]*Math.cos(el),Math.sin(el),alongZ[x]*Math.cos(el)).applyMatrix3(basis);
          const u=ray.x/ray.z,v=ray.y/ray.z,a=u*u+v*v/(ratio*ratio);
          const rr=a/(limit*limit);
          if(rr>=1)continue;
          const t=(distance/71492-Math.sqrt(1-rr))/(1+a);
          const n=ray.set(t*u,t*v/(ratio*ratio),distance/71492-t).normalize();
          const day=Math.sqrt(Math.max(0,n.dot(light)));
          const value=10+212*day*(.9+.1*Math.cos(18*n.y));
          const at=(256*y+x)*4;
          c[at]=value;c[at+1]=value*.91;c[at+2]=value*.8;
        }
      }
    }
    reflectionContext.putImageData(reflectionSky,0,0);
    reflectionContext.fillStyle=coreVisual?'#'+coreVisual.fog.toString(16).padStart(6,'0'):icy?'#acc5cf':remote?'#484951':'#a57f68';
    for(let x=0;x<256;x++){
      const index=Math.floor(((x+128)%256)*ridgeAngles.length/256);
      reflectionContext.fillRect(x,64-ridgeAngles[index]*128/Math.PI,1,ridgeAngles[index]*128/Math.PI+1);
    }
    // Project the near ground into the lower part of the shared panorama.
    // Use a level plane at the landing site, below the 1.65 m eye point.
    // Use the same Gale vertex tint and Curiosity grain as the terrain.
    // Fade the grain with distance to limit aliasing near the horizon.
    {
      const strip=reflectionContext.createImageData(256,64);
      const rgba=strip.data, grain=groundMap.image.data;
      for(let u=0;u<256;u++){
        const a=(u-127.5)*Math.PI/128, cx=Math.cos(a),cz=Math.sin(a);
        for(let v=0;v<64;v++){
          const d=1.65/Math.tan((v+.5)*Math.PI/128);
          const x=cx*d,z=cz*d;
          const at=(v*256+u)*4;
          const k=Math.min(1,d/18);
          let gain=1;
          if(k<1){
            const i=Math.round((.5+x/terrainSize)*terrainSegments);
            const j=Math.round((.5+z/terrainSize)*terrainSegments);
            const red=terrainCol[3*(i+j*(terrainSegments+1))];
            const sx=Math.floor((x+.5*terrainSize)*256/regolithSpan)&255;
            const sz=Math.floor((z+.5*terrainSize)*256/regolithSpan)&255;
            const sample=grain[4*(sx+sz*256)];
            gain+=clamp((red-.25)*1.35+(sample-127)*.0036/(1+d*.29),-.40,.36)*(1-k);
          }
          if(remote){
            const tint=coreWorld?coreVisual.ground:icy?0x9cbbc9:0x37373b;
            rgba[at]=((tint>>16)&255)*gain;rgba[at+1]=((tint>>8)&255)*gain;rgba[at+2]=(tint&255)*gain;rgba[at+3]=255;
            continue;
          }
          rgba[at]=(108+57*k)*gain;
          rgba[at+1]=(78+49*k)*gain;
          rgba[at+2]=(63+41*k)*gain;
          rgba[at+3]=255;
        }
      }
      reflectionContext.putImageData(strip,0,64);
    }
    // The horizon and rocks use the same longitude convention. Project
    // the visible boulders in the lower hemisphere of the fixed site map.
    const rockPaint=icy?['#495962','#73868c','#dae9e5']:
      remote?['#1d1b1c','#35363a','#93918c']:['#452b23','#694337','#b47b5b'];
    for(const rock of rockRecords){
      const d=Math.hypot(rock.x,rock.z);
      const x=128+Math.atan2(rock.z,rock.x)*128/Math.PI;
      const y=64+Math.atan2(1.65-heightAt(rock.x,rock.z),d)*128/Math.PI;
      const w=rock.scaleX*128/(Math.PI*d),h=rock.top*128/(Math.PI*d);
      const sunSide=Math.cos((x-128)*Math.PI/128)*solar.z-Math.sin((x-128)*Math.PI/128)*solar.x;
      reflectionContext.fillStyle=rockPaint[0];
      reflectionContext.beginPath();
      reflectionContext.ellipse(x-.35*w*sunSide,y,w*1.2,h*.27,0,0,2*Math.PI);
      reflectionContext.fill();
      reflectionContext.fillStyle=rockPaint[1];
      reflectionContext.beginPath();
      reflectionContext.moveTo(x-w,y);
      reflectionContext.lineTo(x-.56*w,y-.81*h);
      reflectionContext.lineTo(x+.30*w,y-h);
      reflectionContext.lineTo(x+w,y-.17*h);
      reflectionContext.fill();
      reflectionContext.fillStyle=rockPaint[2];
      reflectionContext.fillRect(x-.51*w+.35*w*sunSide,y-.89*h,.82*w,.24*h);
    }
    // Install alpha in plain bytes after the painting operations. Canvas
    // compositing would otherwise discard RGB where the sky signal is zero.
    const sitePixels=reflectionContext.getImageData(0,0,256,128).data;
    for(let i=0;i<32768;i++)sitePixels[4*i+3]=cloudValue((127-(i>>8))*256+(i&255))*17;
    const visorEnvironment=texture(new T.DataTexture(new Uint8Array(sitePixels.buffer),256,128));
    visorEnvironment.flipY=true;
    visorEnvironment.generateMipmaps=true;
    visorEnvironment.minFilter=T.LinearMipmapLinearFilter;
    visorEnvironment.magFilter=T.LinearFilter;
    skyMat.uniforms.siteSky.value=visorEnvironment;
    // Retain the equirectangular map. A filtered cube atlas for a single
    // small specular lobe would need two extra targets at first egress.
    visorEnvironment.wrapS = T.RepeatWrapping;
    if (T.SRGBColorSpace) visorEnvironment.colorSpace = T.SRGBColorSpace;
    visorEnvironment.needsUpdate = true;

    // Reuse the visor's site panorama for a soft, angle-dependent helmet coat.
    function addSiteHelmetReflection(helmetMaterial) {
      helmetMaterial.onBeforeCompile = shader => {
        shader.uniforms.sitePanorama = { value: visorEnvironment };
        shader.uniforms.siteSolarDirection = { value: solar };
        shader.fragmentShader = 'uniform sampler2D sitePanorama;\nuniform vec3 siteSolarDirection;\n' + shader.fragmentShader;
        shader.fragmentShader = shader.fragmentShader.replace('#include <opaque_fragment>', `
          vec3 eyeDirection = normalize(vViewPosition);
          vec3 reflectedView = reflect(-eyeDirection, normal);
          vec3 reflectedWorld = inverseTransformDirection(reflectedView, viewMatrix);
          vec2 siteUv = vec2(atan(reflectedWorld.z, reflectedWorld.x),
            asin(clamp(reflectedWorld.y, -1.0, 1.0))) * vec2(.15915494, .31830989) + .5;
          float reflectionLod = .34 + 1.42 * roughnessFactor;
          vec3 siteLight = textureLod(sitePanorama, siteUv, reflectionLod).rgb;
          float viewCos = clamp(dot(eyeDirection, normal), 0.0, 1.0);
          float coatFresnel = .045 + .955 * pow(1.0 - viewCos, 5.0);
          float solarAlignment = max(dot(reflectedWorld, siteSolarDirection), 0.0);
          float solarGlint = pow(solarAlignment, mix(92.0, 21.0, roughnessFactor));
          outgoingLight += siteLight * vec3(.16, .155, .14) * coatFresnel;
          outgoingLight += vec3(1.0, .91, .76) * (.045 * solarGlint * coatFresnel);
          #include <opaque_fragment>
        `);
      };
    }


    if(split)yield;
    const suitFabric = material(new T.MeshStandardMaterial({
      color: 0xced3de, map: suitFabricMap, bumpMap: suitFabricMap, bumpScale: 0.014, roughness: 0.96, metalness: 0
    }));
    const suitShell = material(new T.MeshStandardMaterial({ color: 0xd5d1c7, roughness: 0.76, metalness: 0.02 }));
    const gloveMat = material(new T.MeshStandardMaterial({
      color: 0xffffff, vertexColors: true, map: suitFabricMap,
      bumpMap: suitFabricMap, bumpScale: 0.006, roughness: 0.94, metalness: 0
    }));
    // Reflect in world space, including the moving observer. Use the actual
    // lander taper and plating near the ramp. The distant sky and ridgeline
    // are fixed at the field site. The legs and mast are below this LOD.
    const visorCoat = material(new T.ShaderMaterial({
      uniforms:{ environmentStrip:{value:visorEnvironment},sunward:{value:solar},
        bodyCenter:{value:ship.position}, hullPrint:{value:plating} },
      vertexShader:`
        varying vec3 sitePoint, outerNormal;
        varying vec2 lensUv;
        void main(){
          vec4 p=modelMatrix*vec4(position,1.);
          sitePoint=p.xyz;
          lensUv=uv;
          // Polished outer dome. Use continuous slopes across the molded
          // liner sections so the reflected horizon stays continuous.
          vec2 r=position.xy-vec2(0.,-.032);
          float depth=sqrt(max(.105,1.-dot(r*r,vec2(1.08,1.20))));
          vec3 optic=normalize(vec3(r*vec2(1.01,1.19),-depth));
          outerNormal=normalize((vec4(normalMatrix*optic,0.)*viewMatrix).xyz);
          gl_Position=projectionMatrix*viewMatrix*p;
        }`,
      fragmentShader:`
        varying vec3 sitePoint, outerNormal;
        varying vec2 lensUv;
        uniform vec3 sunward,bodyCenter;
        uniform sampler2D environmentStrip,hullPrint;
        void main(){
          vec3 n=normalize(outerNormal);
          vec3 eye=normalize(cameraPosition-sitePoint);
          vec3 ray=reflect(-eye,n);
          float mu=clamp(dot(n,eye),0.,1.);
          float width=max(length(dFdx(ray)),length(dFdy(ray)));
          vec2 coord=vec2(atan(ray.z,ray.x),asin(clamp(ray.y,-1.,1.)))
                    *vec2(.15915494,.31830989)+.5;
          // One filtered reflection serves both the inner gold film and the
          // rougher dielectric coat. The grazing-angle offset softens the
          // reflection without adding another texture read.
          float mip=clamp(log2(max(1.,width*36.)),0.,5.);
          vec3 incoming=textureLod(environmentStrip,coord,mip).rgb;
          // Use the source in the landing scene. Both lobes track the light.
          // Integrate a small source over the projected pixel cone.
          vec3 delta=ray-sunward;
          float solarDistance=dot(delta,delta);
          float spread=.00052+.28*width*width;
          float core=exp(-solarDistance/spread)*(.011/spread);
          float glow=.0015/(.003+solarDistance);
          float sunVisible=1.;
          // Solve |p.xz + t*d.xz| = radius(p.y + t*d.y) for the first
          // forward intersection. Use a stable root for a grazing ray.
          vec3 p=sitePoint-bodyCenter;
          const float taper=.55/4.55;
          float radius=2.05-(p.y-.775)*taper;
          float a=dot(ray.xz,ray.xz)-taper*taper*ray.y*ray.y;
          float b=dot(p.xz,ray.xz)+radius*taper*ray.y;
          float c=dot(p.xz,p.xz)-radius*radius;
          float det=b*b-a*c;
          if(det>0. && b<0. && c>0.){
            float t=c/(sqrt(det)-b);
            vec3 hit=p+t*ray;
            float v=(hit.y-.775)/4.55;
            if(v>0. && v<1.){
              vec3 normalHull=normalize(vec3(hit.x,taper*length(hit.xz),hit.z));
              vec2 hullUv=vec2(fract(atan(-hit.z,hit.x)*.15915494+1.),v);
              float lod=max(.8,log2(max(1.,width*t*56.)));
              vec3 hull=textureLod(hullPrint,hullUv,lod).rgb;
              if(hit.x>0. && abs(hit.z)<hit.x*.414214 && hit.y>1.04 && hit.y<3.05)
                hull=vec3(.021,.023,.025);
              float lambert=max(0.,dot(normalHull,sunward));
              incoming=hull*(vec3(.20,.195,.19)+vec3(1.65,1.55,1.36)*lambert);
              sunVisible=0.;
            }
          }
          // A selective gold layer under a clear abrasion shield. The
          // second interface reflects the bright inner edge of the seal.
          float fresnel=1.-mu;
          float f2=fresnel*fresnel;
          float coat=.038+.962*f2*f2*fresnel;
          vec3 metal=mix(vec3(.928,.595,.233),vec3(.93,.82,.68),f2);
          vec3 response=vec3(coat)+metal*(1.-coat)*(1.-coat)/(1.-coat*metal);
          vec2 margin=min(lensUv,1.-lensUv);
          float edge=min(margin.x,margin.y);
          float px=max(.002,min(.075,fwidth(edge)));
          float brow=smoothstep(.64,.95,lensUv.y);
          float seat=smoothstep(-px,.07+.055*brow+px,edge);
          float lip=1.-smoothstep(.002,.017+px,abs(edge-.043));
          float horizon=1.-smoothstep(.0,.078+width,abs(ray.y));
          // Below the chin the near field is occluded by the suit yoke.
          float collar=smoothstep(.67,.93,-ray.y)*smoothstep(.02,.25,.52-lensUv.y);
          vec3 skyReturn=incoming*(.41+.58*smoothstep(.05,.49,max(incoming.r,incoming.g)));
          vec3 glass=(skyReturn+vec3(.012,.009,.006))*response;
          glass+=horizon*response*min(incoming+.009,vec3(.21))*.52;
          glass=mix(glass,vec3(.084,.057,.029),collar*.60);
          glass+=f2*vec3(.14,.112,.097)+lip*vec3(.042,.028,.016);
          glass*=.22+.78*seat;
          glass+=sunVisible*seat*(core*vec3(1.,.95,.82)+glow*vec3(.57,.37,.19));
          gl_FragColor=vec4(glass,1.);
          #include <tonemapping_fragment>
          #include <colorspace_fragment>
        }`
    }));
    const packDark = material(new T.MeshStandardMaterial({ color: 0x30383a, roughness: 0.54, metalness: 0.22 }));
    const hoseMat = material(new T.MeshStandardMaterial({ color: 0x3a4447, roughness: 0.76, metalness: 0.035 }));
    const portMat = material(new T.MeshStandardMaterial({ color: 0xd69660, roughness: 0.28, metalness: 0.58 }));

    // The two elbows bend independently. Their pressure rings have
    // identical cross sections and can use the same vertex buffers.
    const ringShapes = new Map();
    function suitRing(parent, radius, tubeRadius, mat, x, y, z, sx, sy) {
      const key = radius + '/' + tubeRadius;
      let shape = ringShapes.get(key);
      if (!shape) {
        shape = geometry(new T.TorusGeometry(radius, tubeRadius, 6, 18));
        ringShapes.set(key, shape);
      }
      const ring = mesh(parent, shape, mat, x, y, z);
      ring.rotation.x = Math.PI / 2;
      if (sx !== undefined) ring.scale.set(sx, sy === undefined ? sx : sy, 1);
      return ring;
    }
    function addSuitInstances(parent, mat, entries, shape=boxGeo) {
      const instanced = new T.InstancedMesh(shape, mat, entries.length);
      parent.add(instanced);
      const item = new T.Object3D();
      entries.forEach(function (entry, index) {
        item.position.set(entry[0], entry[1], entry[2]);
        item.rotation.set(entry[6] || 0, entry[7] || 0, entry[8] || 0);
        item.scale.set(entry[3], entry[4], entry[5]);
        item.updateMatrix();
        instanced.setMatrixAt(index, item.matrix);
        if(entry[9]!==undefined)instanced.setColorAt(index,new T.Color(entry[9]));
      });
      instanced.instanceMatrix.needsUpdate = true;
      return instanced;
    }

    if(split)yield;
    // The trunk and its equipment share a fitted scale. The grip diameter
    // stays fixed in world space, so the hands retain their original size.
    const trunkScale=.852, waistHeight=.87, hipHeight=waistHeight+.064, hipWidth=.124;
    const torso = group(avatar, 0, waistHeight, 0);
    torso.scale.setScalar(trunkScale);
    // Fit the pressure layer and all its buckles to the same section.
    // Keep the joints in uniform space for the grip and leg solvers.
    const jacket=group(torso);
    jacket.scale.set(.764,1,.700);
    // A tailored pressure hull tapers at the waist and broadens through the rib cage.
    // Extra profile stations carry shallow cloth compression around the waist,
    // ribs and shoulder roots without changing the suit's overall proportions.
    const torsoAnchors = [
      new T.Vector2(0.232, 0), new T.Vector2(0.239, 0.06), new T.Vector2(0.247, 0.13),
      new T.Vector2(0.266, 0.18), new T.Vector2(0.282, 0.205), new T.Vector2(0.302, 0.235),
      new T.Vector2(0.324, 0.265), new T.Vector2(0.339, 0.305), new T.Vector2(0.348, 0.335),
      new T.Vector2(0.353, 0.37), new T.Vector2(0.356, 0.405), new T.Vector2(0.354, 0.455),
      new T.Vector2(0.347, 0.495), new T.Vector2(0.335, 0.545), new T.Vector2(0.319, 0.585),
      new T.Vector2(0.299, 0.625), new T.Vector2(0.266, 0.685), new T.Vector2(0.221, 0.72),
      new T.Vector2(0.165, 0.735)
    ];
    const torsoCurve = new T.CatmullRomCurve3(
      torsoAnchors.map(function (point) { return new T.Vector3(point.x, point.y, 0); }),
      false, 'centripetal'
    );
    const torsoProfile = torsoCurve.getPoints(36).map(function (point) {
      return new T.Vector2(point.x, point.y);
    });
    // Four extra angular stations at each load strap. Keep the original
    // radial stations for the chest, upper arms and pack. The retaining
    // bands deform with the pressure layer, with no separate render pass.
    const courses=[];
    for(let i=0;i<=36;i++){
      const angle=i*Math.PI/18;
      if(i===3||i===14||i===22||i===33){
        for(const edge of [-.111,-.084,0,.084,.111])courses.push([angle+edge,Math.abs(edge)<=.084]);
      }else courses.push([angle,false]);
    }
    const pressureHullGeometry=geometry(new T.LatheGeometry(torsoProfile,courses.length-1));
    const hullPosition = pressureHullGeometry.attributes.position;
    const hullTint = new Uint8Array(hullPosition.count * 3);
    for (let vertex = 0; vertex < hullPosition.count; vertex++) {
      const course=courses[Math.floor(vertex/torsoProfile.length)];
      const radius=torsoProfile[vertex%torsoProfile.length].x;
      const x=radius*Math.sin(course[0]),z=radius*Math.cos(course[0]),y=hullPosition.getY(vertex);
      pressureHullGeometry.attributes.uv.setX(vertex,course[0]/(Math.PI*2));
      if (radius < 1e-5) continue;
      const angle = Math.atan2(z, x);
      const frontAngle = Math.atan2(Math.abs(x),-z);
      // The shoulder webbing moves out toward the deltoid as it rises.
      // A narrow, shared surface mask keeps each strap seated on the hull.
      const strapPath = .698 + .035 * (y - .43);
      const strapDelta = Math.abs(frontAngle - strapPath);
      const strapLength = smoothRamp((y - .105) / .06) * (1 - smoothRamp((y - .699) / .045));
      const strapBody = smoothRamp((.106 - strapDelta) / .018) * strapLength;
      const strapCrown = Math.exp(-Math.pow(strapDelta / .112, 4)) * strapLength;
      const strapEdgePress = Math.exp(-Math.pow((strapDelta - .139) / .027, 2)) * strapLength;
      const strapBinding = Math.exp(-Math.pow((strapDelta - .091) / .008, 2)) * strapLength;
      const strapStitch = Math.exp(-Math.pow((strapDelta - .073) / .008, 2)) * strapLength;
      const keeperHeight = (Math.exp(-Math.pow((y - .296) / .018, 2))
        + Math.exp(-Math.pow((y - .579) / .017, 2))) * strapBody;
      const anchorHeight = (Math.exp(-Math.pow((y - .171) / .024, 2))
        + Math.exp(-Math.pow((y - .654) / .022, 2))) * strapBody;
      const compressionBand = (
        Math.exp(-Math.pow((y - (.228 + .018 * Math.sin(frontAngle * 3))) / .021, 2))
        + Math.exp(-Math.pow((y - (.514 - .015 * Math.sin(frontAngle * 2))) / .027, 2))
        + Math.exp(-Math.pow((y - (.608 + .012 * Math.sin(frontAngle * 4))) / .020, 2))
      ) * Math.exp(-Math.pow((strapDelta - .145) / .048, 2)) * strapLength;
      const sway = 0.015 * Math.sin(angle * 2 + 0.48) + 0.007 * Math.sin(angle * 3 - 1.3)
        + 0.003 * Math.sin(angle * 4 + 0.9);
      const frontBack = 0.58 + 0.42 * Math.abs(Math.sin(angle));
      const waistGather = Math.exp(-Math.pow((y - 0.168 - sway) / 0.048, 2));
      const waistCrease = Math.exp(-Math.pow((y - 0.188 - sway * 1.1) / 0.021, 2));
      const midGather = Math.exp(-Math.pow((y - 0.239 + sway * 0.35) / 0.064, 2));
      const midCrease = Math.exp(-Math.pow((y - 0.258 + sway * 0.5) / 0.025, 2));
      const ribGather = Math.exp(-Math.pow((y - 0.33 + sway * 0.55) / 0.07, 2));
      const ribCrease = Math.exp(-Math.pow((y - 0.346 + sway * 0.55) / 0.023, 2));
      const shoulderGather = Math.exp(-Math.pow((y - 0.574 - sway * 0.3) / 0.05, 2));
      const shoulderCrease = Math.exp(-Math.pow((y - 0.592 - sway * 0.35) / 0.024, 2));
      const axillaWeight = Math.pow(Math.abs(Math.cos(angle)), 4);
      const axillaShift = 0.010 * Math.sin(angle * 2 + 0.38) + 0.004 * Math.sin(angle * 3 - 0.7);
      const axillaRidge = Math.exp(-Math.pow((y - (0.526 + axillaShift * 0.7)) / 0.034, 2)) * axillaWeight;
      const axillaCrease = Math.exp(-Math.pow((y - (0.55 + axillaShift)) / 0.026, 2)) * axillaWeight;
      const axillaCreaseLow = Math.exp(-Math.pow((y - (0.578 + axillaShift * 1.2)) / 0.031, 2)) * axillaWeight;
      const clothDrape = Math.sin(angle * 3 + y * 13 + 0.4) * Math.exp(-Math.pow((y - 0.3) / 0.2, 2));
      const pelvisContact = Math.exp(-Math.pow((y - (0.082 + sway * 0.25)) / 0.027, 2));
      const pelvisRoll = Math.exp(-Math.pow((y - (0.119 + sway * 0.3)) / 0.038, 2));
      // Shallow paired chest volumes and a softer sternum channel shape the
      // pressure layer without changing its fitted shoulder and arm joins.
      const chestPad = Math.exp(-Math.pow((y - .417) / .18, 2));
      const pectoralContour = Math.exp(-Math.pow((frontAngle - .315) / .235, 2)) * chestPad;
      const frontChest = Math.exp(-Math.pow(frontAngle / .62, 4)) * chestPad;
      const sternumChannel = Math.exp(-Math.pow(frontAngle / .105, 2)) * chestPad;
      // A short chest tape joins both shoulder runs behind the instrument.
      // Its ends remain visible beside the housing and tie the load into the yoke.
      const chestTape = Math.exp(-Math.pow((y - .438) / .019, 2))
        * smoothRamp((.91 - frontAngle) / .16) * smoothRamp((-z - .015) / .10);
      const chestTapeEdge = Math.exp(-Math.pow((Math.abs(y - .438) - .024) / .008, 2))
        * smoothRamp((.91 - frontAngle) / .16) * smoothRamp((-z - .015) / .10);

      // A shallow, shaped sternum panel, stitched side joins and a shoulder yoke
      // break the pressure hull into fitted textile sections.
      const panelHeight = smoothRamp((y - 0.235) / 0.065) * (1 - smoothRamp((y - 0.645) / 0.075));
      const panelWidth = 0.62 - 0.065 * smoothRamp((y - 0.53) / 0.12);
      const sternumPanel = smoothRamp((panelWidth - frontAngle) / 0.105) * panelHeight;
      const panelEdge = Math.exp(-Math.pow((frontAngle - panelWidth) / 0.034, 2)) * panelHeight;
      const panelRidge = Math.exp(-Math.pow((frontAngle - panelWidth + 0.046) / 0.026, 2)) * panelHeight;
      const pocketCentreAngle = 0.405 + 0.016 * Math.sin(angle * 2 + 0.3);
      const pocketCentreHeight = 0.505 + 0.008 * Math.sin(angle * 2 - 0.2);
      const pocketAcross = Math.abs(frontAngle - pocketCentreAngle) / 0.18;
      const pocketVertical = Math.abs(y - pocketCentreHeight) / 0.052;
      const pocketDistance = Math.pow(Math.pow(pocketAcross, 4) + Math.pow(pocketVertical, 4), 0.25);
      const pocketFill = (1 - smoothRamp((pocketDistance - 0.64) / 0.58)) * sternumPanel;
      const pocketEdge = Math.exp(-Math.pow((pocketDistance - 0.88) / 0.15, 2)) * sternumPanel;
      const pocketLip = Math.exp(-Math.pow((pocketVertical - 0.68) / 0.16, 2)) * pocketFill;
      const sideJoin = Math.exp(-Math.pow((Math.abs(Math.cos(angle)) - 0.985) / 0.065, 2)) * panelHeight;
      const shoulderArc = Math.abs(Math.sin(angle));
      const backWrap = smoothRamp((z + .025) / .14);
      const yokeTopY = .690 - .012 * shoulderArc + .006 * backWrap;
      const yokeBottomY = .527 + .046 * shoulderArc + .030 * backWrap;
      const yoke = smoothRamp((y - (yokeBottomY - .010)) / .035);
      const yokeSeam = Math.exp(-Math.pow((y - yokeTopY + sway * 0.10) / 0.014, 2));
      const yokePiping = Math.exp(-Math.pow((y - yokeBottomY - .014) / .010, 2));
      // A narrower abdominal insert sits between the waist seal and the
      // chest controls. Its curved edges follow the harness and belt.
      const abdomenHeight = smoothRamp((y - .151) / .032) * (1 - smoothRamp((y - .278) / .038));
      const abdomenWidth = .465 + .075 * smoothRamp((y - .17) / .075);
      const abdomenPanel = smoothRamp((abdomenWidth - frontAngle) / .080) * abdomenHeight;
      const abdomenEdge = Math.exp(-Math.pow((frontAngle - abdomenWidth) / .024, 2)) * abdomenHeight;
      const abdomenHem = Math.exp(-Math.pow((y - .158) / .012, 2)) * smoothRamp((.58 - frontAngle) / .12);
      const panelRelief = 0.030 * sternumPanel + 0.010 * panelRidge - 0.019 * panelEdge - 0.010 * sideJoin
        + .012 * abdomenPanel - .008 * abdomenEdge;
      const yokeRelief = 0.026 * yoke - 0.008 * yokeSeam + 0.003 * yokePiping;
      const scale = 1 + frontBack * (0.028 * waistGather - 0.046 * waistCrease
        + 0.021 * midGather - 0.032 * midCrease + 0.015 * ribGather - 0.032 * ribCrease
        + 0.017 * shoulderGather - 0.025 * shoulderCrease + 0.008 * clothDrape
        + panelRelief + yokeRelief - .004 * abdomenHem + 0.009 * pelvisRoll - 0.016 * pelvisContact
        + 0.018 * pectoralContour + 0.016 * frontChest - 0.007 * sternumChannel
        + 0.008 * chestTape - 0.003 * chestTapeEdge)
        + 0.014 * axillaRidge - 0.022 * axillaCrease - 0.014 * axillaCreaseLow;
      const strapRelief = .024 * strapCrown + .005 * strapBinding - .010 * strapEdgePress
        + .0035 * keeperHeight + .002 * anchorHeight - .006 * compressionBand;
      const outer = scale + strapRelief / radius;
      const ribVolume=Math.exp(-Math.pow((y-.405)/.235,2));
      const waistTaper=Math.exp(-Math.pow((y-.155)/.135,2));
      const shoulderTaper=Math.exp(-Math.pow((y-.645)/.115,2));
      // Keep the ribs broad enough to read as a pressure garment, while the
      // tapered waist and shoulder root stay inside the fitted controls.
      const width=.951-.138*ribVolume-.050*waistTaper-.051*shoulderTaper;
      // End the raised straps beneath the collar. Leave the shoulder
      // profile unchanged below the joint and roll the coat inward above it.
      const neckTuck=1-.118*smoothRamp((y-.645)/.05);
      // Integrate the stretch panel below the webbing into the lower
      // four courses. Turn its lip in under the belt and into the liner.
      const insert=1-smoothRamp((y-.086)/.032);
      const seamPath=.24+1.78*y;
      const seamLine=Math.exp(-Math.pow((frontAngle-seamPath)/.078,2))*insert;
      const roll=Math.cos(y*100+1.4*Math.cos(frontAngle*4))*insert;
      const waistDepth=1-.075*insert+.024*roll-.02*seamLine;
      const cinch=smoothRamp((y-.16)/.125)*smoothRamp((.536-y)/.225);
      const flank=Math.abs(x)/radius;
      const fitBody=1-.125*cinch*(.77+.23*flank);
      const fitFront=1-.129*cinch*smoothRamp(-z/.145);
      const ripple=.015*cinch*Math.sin(84*y+3.2*frontAngle)*Math.min(1,flank*1.5);
      const chestFit=fitBody+ripple;
      hullPosition.setXYZ(vertex,x*outer*width*neckTuck*chestFit,y,z*outer*neckTuck*waistDepth*(fitFront+ripple)*(1-.08*smoothRamp((.425-y)/.27)));

      const waistAO = Math.exp(-Math.pow((y - 0.17 - sway) / 0.036, 2));
      const ribAO = Math.exp(-Math.pow((y - 0.345 + sway * 0.55) / 0.031, 2));
      const underarmAO = Math.exp(-Math.pow((y - 0.579) / 0.063, 2))
        * Math.pow(Math.abs(Math.cos(angle)), 5);
      const seamAO = Math.exp(-Math.pow((y - 0.625 + 0.018 * Math.sin(angle * 2)) / 0.027, 2));
      const dust = Math.max(0, Math.min(1, (0.34 - y) / 0.34))
        * (0.25 + 0.75 * Math.abs(Math.sin(angle)));
      const collar = smoothRamp((y - (yokeTopY - .024)) / .048);
      const shadowBack = smoothRamp((z - 0.028) / 0.19);
      const panelShade = .082 * sternumPanel + .115 * panelEdge + .052 * sideJoin
        + .035 * pocketFill + .065 * pocketEdge - .012 * pocketLip;
      // The strap shadow is narrow. This keeps the pale hull clean beside
      // the raised webbing instead of spreading a broad dark gradient.
      const strapContact = .12 * strapEdgePress + .035 * strapBody;
      const occlusion = Math.min(0.68, 0.035 + strapContact + 0.27 * collar + 0.35 * shadowBack + 0.23 * waistAO + 0.15 * ribAO
        + 0.31 * underarmAO + 0.15 * seamAO + 0.060 * yokeSeam + 0.065 * axillaCrease + 0.045 * axillaCreaseLow
        + 0.085 * pelvisContact);
      const contactWear = Math.min(0.105, 0.044 * underarmAO + 0.029 * seamAO
        + 0.020 * pelvisContact + 0.016 * strapEdgePress + 0.008 * compressionBand);
      hullTint[vertex * 3] = Math.round(31 * (1 - occlusion - panelShade - 0.015 * yokeSeam + 0.024 * dust - contactWear * 0.42));
      hullTint[vertex * 3 + 1] = Math.round(46 * (1 - occlusion - panelShade * 0.74 - 0.010 * yokeSeam + 0.010 * dust - contactWear * 0.78));
      hullTint[vertex * 3 + 2] = Math.round(78 * (1 - occlusion - panelShade * 0.42 + 0.004 * yokeSeam - 0.018 * dust - contactWear));
      // Graphite underarm gussets run from the cuff of the yoke to
      // the webbing, with wear along the raised sternum seam.
      // Keep the reinforced side gussets narrow and away from the front
      // webbing. The yoke shares the hull cloth and remains under the straps.
      const panel=smoothRamp((frontAngle-.94)/.11)*(1-smoothRamp((frontAngle-1.27)/.10))
        *smoothRamp((y-.17)/.075)*(1-smoothRamp((y-.555)/.08));
      for(let c=0;c<3;c++)hullTint[vertex*3+c]*=1-(.34-.035*c)*panel;

      if(insert>0){
        const facing=(1-smoothRamp((frontAngle-seamPath)/.12))*insert;
        for(let c=0;c<3;c++){
          const tone=.36+.032*c+.28*facing-.18*seamLine+.095*roll;
          hullTint[vertex*3+c]*=lerp(1,tone,insert);
        }
      }
      if(yoke>.01){
        const yokeTone=[32,48,76];
        const pipingTone=[132,91,59];
        const yokeMix=.973*yoke;
        const pipingMix=.23*yokePiping;
        for(let c=0;c<3;c++){
          const index=vertex*3+c;
          const fabric=hullTint[index]*(1-yokeMix)+yokeTone[c]*yokeMix;
          hullTint[index]=Math.round(fabric*(1-pipingMix)+pipingTone[c]*pipingMix);
        }
      }

      if(abdomenPanel>.01){
        const panelTone=[31,47,76];
        const edgeTone=[119,109,92];
        const panelMix=.24*abdomenPanel;
        const edgeMix=.20*abdomenEdge+.16*abdomenHem;
        for(let c=0;c<3;c++){
          const index=vertex*3+c;
          const fabric=hullTint[index]*(1-panelMix)+panelTone[c]*panelMix;
          hullTint[index]=Math.round(fabric*(1-edgeMix)+edgeTone[c]*edgeMix);
        }
      }

      if(chestTape>.01){
        const tapeTint=[31,38,39];
        const tapeBinding=[83,72,57];
        const edgeMix=.36*chestTapeEdge;
        const bodyMix=.68*chestTape;
        for(let c=0;c<3;c++){
          const index=vertex*3+c;
          const base=hullTint[index]*(1-bodyMix)+tapeTint[c]*bodyMix;
          hullTint[index]=Math.round(base*(1-edgeMix)+tapeBinding[c]*edgeMix);
        }
      }

      if(strapBody>.01){
        // The existing fabric map supplies the fine yarn grain. These low
        // contrast tints define webbing, binding and the two stitched rows.
        const yarn=2.6*Math.sin(y*128+course[0]*18)*Math.sin(y*42-course[0]*7);
        const webbing=[34+yarn,51+yarn,76+yarn];
        const binding=[24,39,58];
        const thread=[78,96,120];
        const keeper=[24,38,56];
        const anchor=[37,55,79];
        const centreRib=[37+yarn,54+yarn,78+yarn];
        const centreMix=.24*Math.exp(-Math.pow(strapDelta/.024,2))*strapLength;
        for(let c=0;c<3;c++){
          const index=vertex*3+c;
          let value=hullTint[index]*(1-strapBody)+webbing[c]*strapBody;
          const bindMix=.62*strapBinding;
          value=value*(1-bindMix)+binding[c]*bindMix;
          const stitchMix=.43*strapStitch;
          value=value*(1-stitchMix)+thread[c]*stitchMix;
          value=value*(1-centreMix)+centreRib[c]*centreMix;
          const keeperMix=.70*keeperHeight;
          value=value*(1-keeperMix)+keeper[c]*keeperMix;
          const anchorMix=.58*anchorHeight;
          value=value*(1-anchorMix)+anchor[c]*anchorMix;
          hullTint[index]=Math.max(0,Math.min(255,Math.round(value)));
        }
      }

    }
    for(let i=0;i<hullPosition.count;i++){
      const x=Math.abs(hullPosition.getX(i)),y=hullPosition.getY(i),z=hullPosition.getZ(i);
      const k=i*3;
      // The shoulder guard shares a separate moulding with the lock.
      // Leave the fabric below it continuous through the opening.
      const angle=Math.atan2(hullPosition.getX(i),-z);
      const drape=.008*Math.sin(66*y+6*x-.9)*smoothRamp((y-.166)/.13)*smoothRamp((.41-y)/.18)
        *smoothRamp((Math.abs(Math.abs(angle)-.69)-.08)/.22);
      hullPosition.setX(i,hullPosition.getX(i)+Math.sin(angle)*drape);
      hullPosition.setZ(i,z-Math.cos(angle)*drape);
      hullTint[k]*=.88;hullTint[k+1]*=.84;hullTint[k+2]*=.73;
    }
    hullPosition.needsUpdate = true;
    pressureHullGeometry.setAttribute('color', new T.BufferAttribute(hullTint, 3, true));
    pressureHullGeometry.computeVertexNormals();
    const hullFabric = material(suitFabric.clone());
    hullFabric.vertexColors = true;
    const pressureHull = mesh(jacket, pressureHullGeometry, hullFabric);
    pressureHull.scale.z = 0.82;
    // Raised webbing follows the fitted hull over the chest and pack side.
    // Its vertices reuse the hull's angular courses and profile rows, so the
    // orange tapes stay seated as the torso leans and turns.
    const harnessPositions = [];
    const harnessColors = [];
    const harnessIndices = [];
    const harnessOffsets = [-0.111, -0.084, 0, 0.084, 0.111];
    // The fasteners and the oxygen displays keep their safety colours.
    // Sample the saved dye once. Reject malformed old swatches before
    // passing a value to the renderer or using it to tint a vertex.
    const dyeRGB=value=>typeof value==='string'&&/^#[0-9a-f]{6}$/i.test(value)
      ? new T.Color(value).toArray() : null;
    const tapeDye=dyeRGB(options.fieldDye?.tape);
    const harnessOrange = tapeDye&&options.fieldDye.tape.toLowerCase()!=='#d46a32'
      ?tapeDye.map(value=>Math.round(15+199*value)):[195,54,13];
    const harnessEdgeTone = [0.23, 1.12, .87, 1.12, 0.23];
    const hullNormal = pressureHullGeometry.attributes.normal;
    function harnessCourseSet(center) {
      return harnessOffsets.map(function (offset) {
        const target = center + offset;
        return courses.findIndex(function (course) { return Math.abs(course[0] - target) < 0.002; });
      });
    }
    function addHarnessRun(courseSet) {
      // Carry each end under the waist band or into the shoulder yoke.
      // These bounds add at most three profile rows to the four runs.
      const firstRow = torsoProfile.findIndex(function (point) { return point.y >= 0.12; });
      let lastRow = firstRow;
      for (let row = firstRow; row < torsoProfile.length; row++) {
        if (torsoProfile[row].y > 0.705) break;
        lastRow = row;
      }
      const start = harnessPositions.length / 3;
      const rowCount = lastRow - firstRow + 1;
      for (let row = firstRow; row <= lastRow; row++) {
        const y = torsoProfile[row].y;
        const beltTuck = smoothRamp((y - 0.105) / 0.065);
        const yokeTuck = 1 - smoothRamp((y - 0.68) / 0.025);
        const tuck = Math.min(beltTuck, yokeTuck);
        for (let column = 0; column < courseSet.length; column++) {
          // Stay on the same hull vertices even at the ends. Taper only
          // the height and tint so the strap follows the curved shoulder.
          const sourceIndex = courseSet[column] * torsoProfile.length + row;
          const x = hullPosition.getX(sourceIndex);
          const z = hullPosition.getZ(sourceIndex);
          const normalX = hullNormal.getX(sourceIndex);
          const normalY = hullNormal.getY(sourceIndex);
          const normalZ = hullNormal.getZ(sourceIndex);
          // Convert the hull normal through the shared 0.82 depth scale so
          // the small clearance follows the rendered surface in world space.
          const normalLength = Math.hypot(normalX, normalY, normalZ / 0.82) || 1;
          const nx = normalX / normalLength;
          const ny = normalY / normalLength;
          const nz = (normalZ / 0.82) / normalLength;
          const edge = Math.abs(column - 2) / 2;
          const lift = .001 + (.0025 + .0026 * (1 - edge)) * tuck;
          harnessPositions.push(
            x + nx * lift,
            y + ny * lift,
            z + (nz / 0.82) * lift
          );

          // Match the hull at both tucked ends. Across the strap, a light
          // edge tint gives the existing webbing a quiet bound seam.
          const sourceTint = sourceIndex * 3;
          const edgeTone = harnessEdgeTone[column];
          for (let channel = 0; channel < 3; channel++) {
            const hull = hullTint[sourceTint + channel];
            const weave = (row + column) % 2 ? 1 : 0.70;
            const orange = harnessOrange[channel] * edgeTone * weave;
            harnessColors.push(Math.round(hull + (orange - hull) * tuck));
          }
        }
      }
      for (let row = 0; row < rowCount - 1; row++) {
        for (let column = 0; column < courseSet.length - 1; column++) {
          const a = start + row * courseSet.length + column;
          const b = a + courseSet.length;
          harnessIndices.push(a, a + 1, b, a + 1, b + 1, b);
        }
      }
    }
    for (const side of [-1, 1]) {
      const frontCenter = Math.PI - side * 2 * Math.PI / 9;
      const rearCenter = side > 0 ? Math.PI / 6 : Math.PI * 2 - Math.PI / 6;
      addHarnessRun(harnessCourseSet(frontCenter));
      addHarnessRun(harnessCourseSet(rearCenter));
    }
    const harnessGeometry = geometry(new T.BufferGeometry());
    harnessGeometry.setIndex(harnessIndices);
    harnessGeometry.setAttribute('position', new T.Float32BufferAttribute(harnessPositions, 3));
    harnessGeometry.setAttribute('color', new T.Uint8BufferAttribute(harnessColors, 3, true));
    // Each strap uses five vertices across the webbing. Repeat a short
    // woven strip along its length, without repeating the jacket placket.
    const webUv=new Float32Array(harnessPositions.length/3*2);
    for(let i=0;i<webUv.length/2;i++){
      webUv[i*2]=.305+(i%5)*.022;
      webUv[i*2+1]=.068+1.22*harnessPositions[i*3+1];
    }
    harnessGeometry.setAttribute('uv',new T.BufferAttribute(webUv,2));
    harnessGeometry.computeVertexNormals();
    compactSuitNormals(harnessGeometry);
    const harnessMaterial = material(new T.MeshStandardMaterial({
      color: 0xffffff, map:suitFabricMap, roughness: 0.90, metalness: 0.015, side: T.DoubleSide, vertexColors: true
    }));
    const harnessWebbing = mesh(jacket, harnessGeometry, harnessMaterial);
    harnessWebbing.scale.z = 0.82;
    harnessWebbing.name = 'mars-field-harness-webbing';
    // The seal belongs to the pelvis. Keep the two hip pivots inside
    // the fabric as the upper body leans into the tool or shifts weight.
    // The padded seat follows the pelvis and flattens toward the front.
    const seat=geometry(new T.SphereGeometry(1,mobile?36:48,mobile?24:32));
    const shell=seat.attributes.position, seatShade=new Uint8Array(shell.count*3);
    for(let i=0;i<shell.count;i++){
      const x=shell.getX(i), y=shell.getY(i), z=shell.getZ(i);
      const absX=Math.abs(x);
      const lower=smoothRamp((.28-y)/1.18);
      const front=smoothRamp((-z-.04)/.56);
      // Preserve the full hip sockets. Only lift the cloth between the
      // thighs, with a shallow saddle where the front panels join.
      const centrePanel=1-smoothRamp((absX-.06)/.32);
      // The liner turns under the two hip openings. Shorten the middle
      // of the saddle without changing the reach of either hip joint.
      const seatY=y+Math.max(0,.08-y)*(.255+.25*centrePanel);
      // The trouser yoke runs under the webbing across the back.
      const back=smoothRamp((z-.02)/.47);
      const hem=y-.21+.245*absX-.03*Math.sin(x*4.5);
      const creaseY=Math.exp(-Math.pow(hem/.047,2));
      const topstitch=Math.exp(-Math.pow((hem-.068)/.053,2));
      const fly=Math.exp(-Math.pow(x/.036,2));
      const foldY=y+.26+.43*absX+.055*Math.sin(10*x+1.5);
      const diagonal=Math.exp(-Math.pow(foldY/.11,2));
      const tension=Math.exp(-Math.pow((foldY+.12)/.13,2));
      const gather=(1+.22*Math.sin(23*y+7*x))*(1-.30*lower);
      const frontFlatten=1-front*(.18+.30*lower);
      const fold=Math.exp(-Math.pow((y-.24+.16*absX)/.12,2));
      const seam=Math.exp(-Math.pow((absX-.59+.14*y)/.10,2));
      const gusset=smoothRamp((.58-absX)/.20)*smoothRamp((.52-y)/.50);
      const upperJoin=Math.exp(-Math.pow((y-.56-.035*absX)/.11,2))*front;
      const panelWidth=.72-.08*smoothRamp((.20-y)/.70);
      const panelTop=.82-.18*absX;
      const panelBottom=-.58+.12*absX;
      const panelAcross=smoothRamp((panelWidth-absX)/.12);
      const panelHeight=smoothRamp((y-(panelBottom-.045))/.09)
        *(1-smoothRamp((y-(panelTop+.045))/.08));
      const pelvicPanel=panelAcross*panelHeight*front;
      const panelTopSeam=Math.exp(-Math.pow((y-panelTop)/.032,2))*panelAcross*front;
      const panelBottomSeam=Math.exp(-Math.pow((y-panelBottom)/.040,2))*panelAcross*front;
      const panelSide=Math.exp(-Math.pow((absX-panelWidth+.018)/.045,2))*panelHeight*front;
      const panelEdge=Math.min(1,panelTopSeam+panelBottomSeam+panelSide);
      const hipJoin=Math.exp(-Math.pow((y-(.58-.17*absX))/.040,2))
        *front*smoothRamp((.78-absX)/.16);
      const hipGusset=Math.exp(-Math.pow((absX-.63)/.15,2))
        *smoothRamp((.12-y)/.58)*front;
      const seamShadow=.18*seam+.16*fold+.12*gusset+.12*upperJoin
        +.15*panelEdge+.19*hipJoin+.08*hipGusset;
      // The darker load panel has a curved bound edge below the webbing.
      // Broad diagonal folds converge at the inseams on each side.
      const line=y-.26+.38*absX-.045*Math.sin(x*5);
      const binding=Math.exp(-Math.pow(line/.082,2));
      const lining=smoothRamp((.06-line)/.22);
      const dart=y+.19+.51*absX-.04*Math.sin(x*8);
      const crease=Math.exp(-Math.pow(dart/.085,2))*front;
      const welt=Math.exp(-Math.pow((dart-.12)/.11,2))*front;
      const hipPanel=clamp(.79+.06*y-.52*seamShadow-.11*lining-.25*binding
        -.17*crease+.14*welt+back*(.07-.42*creaseY+.36*topstitch-.15*diagonal+.15*tension)
        -.31*fly+.035*pelvicPanel-.045*panelEdge,.24,1.12);
      const stitch=(topstitch*back+.42*fly+.34*welt);
      seatShade.set([34*hipPanel+12*stitch,49*hipPanel+9*stitch,68*hipPanel+4*stitch],i*3);
      // Flatten the pad into the proximal thigh. The original scale and
      // hip sockets stay fixed, including while a raised leg flexes.
      const backPanel=back*gather*(.028*topstitch-.031*creaseY-.043*diagonal+.025*tension);
      const relaxed=1-.16*smoothRamp((-y+.045)/.74)*back;
      shell.setXYZ(i,x*(1+.019*fold),seatY,
        z*relaxed*frontFlatten*(1+.03*fold-.014*seam+.02*pelvicPanel-.014*panelEdge-.023*fly
          -.012*hipJoin+.052*welt-.036*crease-.023*binding+backPanel));
    }
    seat.setAttribute('color',new T.BufferAttribute(seatShade,3,true));
    seat.computeVertexNormals();
    const waistSeal=mesh(avatar,seat,hullFabric,0,waistHeight-.015,0);
    waistSeal.scale.set(.207,.15,.132);
    // Dye the pressure garment before the moving cloth records its resting
    // colours. The folds then follow the same dye as the stationary mesh.
    const baseDye=dyeRGB(options.fieldDye?.base);
    function dyePressureCloth(geometry){
      if(!baseDye||options.fieldDye.base.toLowerCase()==='#293f4c')return;
      const c=geometry.attributes.color;
      const [dr,dg,db]=baseDye;
      for(let i=0;i<c.count;i++){
        const r=c.getX(i),g=c.getY(i),b=c.getZ(i);
        const w=smoothRamp(((b-r)/Math.max(.01,b)-.12)/.32);
        if(!w)continue;
        const scale=Math.min(1.2,(r*.21+g*.72+b*.07)*5.95);
        c.setXYZ(i,lerp(r,(.028+.76*dr)*scale,w),
          lerp(g,(.030+.76*dg)*scale,w),lerp(b,(.034+.76*db)*scale,w));
      }
    }
    dyePressureCloth(pressureHullGeometry);
    dyePressureCloth(seat);

    // Chamfered shells, fasteners and catches. They all move with the
    // pressure hull. Reuse one die and one set of normals in a single draw.
    function fitHardware(){
      const rim=[[-.41,-.5],[.41,-.5],[.5,-.37],[.5,.37],[.41,.5],[-.41,.5],[-.5,.37],[-.5,-.37]];
      const vertices=[],indices=[];
      for(const [z,width] of [[-.5,.87],[-.5,.87],[-.29,1],[.5,1],[.5,1]]){
        for(const [x,y] of rim)vertices.push(x*width,y*width,z);
      }
      for(let i=1;i<7;i++)indices.push(0,i+1,i,32,i+32,i+33);
      for(let ring=8;ring<=16;ring+=8){
        for(let i=0;i<8;i++){
          const a=ring+i,b=ring+(i+1)%8;
          indices.push(a,b,a+8,b,b+8,a+8);
        }
      }
      const die=geometry(new T.BufferGeometry());
      die.setAttribute('position',new T.Float32BufferAttribute(vertices,3));
      die.setIndex(indices);
      die.computeVertexNormals();
      const steel=0x838b88,brass=0xb47a48,black=0x202a2e,rubber=0x394448;
      const parts=[];
      function plate(tint,x,y,z,w,h,d,roll=0,yaw=0,pitch=0){
        parts.push([x,y,z,w,h,d,pitch,yaw,roll,tint]);
      }
      // A close graphite controller carries the suit status lights.
      plate(0x242c30,0,.472,-.276,.226,.147,.094);
      plate(0x8d918a,0,.472,-.311,.211,.132,.046);
      plate(0x313a3d,0,.472,-.337,.194,.116,.021);
      plate(0x20292d,0,.472,-.349,.182,.104,.012);
      for(const side of [-1,1]){
        plate(black,.108*side,.470,-.314,.024,.084,.036);
        plate(steel,.109*side,.476,-.331,.015,.052,.012);
        for(const h of [-.039,.039])
          plate(0x8d8c80,.073*side,.472+h,-.357,.009,.009,.005);
      }
      // Both windows show the oxygen that is actually in the suit.
      // Each illuminated segment covers a quarter of the tank.
      const chestGauge=parts.length;
      for(let i=0;i<4;i++)plate(black,-.051+.034*i,.472,-.357,.018,.044,.006);
      plate(0x9faeab,0,.412,-.351,.058,.006,.003);
      for(const s of [-1,1]){
        // Short doubled keepers sit on top of the webbed belt.
        for(const angle of [.71,1.36,2.15,2.48]){
          const x=s*.294*Math.sin(angle),z=-.241*Math.cos(angle);
          const yaw=-s*angle;
          plate(black,x,.140,z,.052,.090,.024,0,yaw);
          plate(0x655f54,x*1.038,.142,z*1.045,.035,.082,.010,0,yaw);
          for(const y of [.112,.169])
            plate(0xaca18b,x*1.053,y,z*1.06,.038,.006,.009,0,yaw);
        }
        // Webbing tabs run down from the rear belt into the hip seams.
        plate(rubber,s*.212,.076,.152,.071,.135,.027,-s*.51,s*.75);
        plate(0x985535,s*.226,.048,.149,.049,.060,.029,-s*.51,s*.75);
        plate(steel,s*.211,.080,.170,.062,.015,.021,-s*.51,s*.75);
        plate(rubber,s*.106,.138,-.218,.033,.064,.038,0,-s*.26);
        plate(steel,s*.106,.138,-.237,.017,.056,.007,0,-s*.26);
      }
      // A dark frame and tongue make the waist buckle easy to read.
      plate(black,0,.137,-.239,.181,.075,.032);
      plate(steel,0,.137,-.257,.112,.051,.012);
      plate(black,-.006,.137,-.266,.060,.034,.010);
      plate(brass,.026,.137,-.273,.016,.024,.009);
      for(const side of [-1,1]){
        plate(rubber,side*.126,.137,-.232,.042,.054,.025,0,side*.08);
        plate(steel,side*.126,.137,-.250,.022,.038,.009,0,side*.08);
      }
      // Shoulder sliders sit over the webbing and lock it to the hull.
      for(const side of [-1,1]){
        const course=courses.findIndex(([theta])=>Math.abs(theta-(Math.PI-side*2*Math.PI/9))<1e-6);
        const idx=course*torsoProfile.length+28;
        const px=hullPosition.getX(idx),py=hullPosition.getY(idx),pz=hullPosition.getZ(idx)*pressureHull.scale.z;
        const yaw=-side*.67;
        function slide(tint,offset,h,w,thickness,depth){
          const z=depth-.32*offset;
          plate(tint,px-Math.sin(yaw)*z,py+offset,pz-Math.cos(yaw)*z,w,h,thickness,0,yaw,.36);
        }
        slide(black,0,.064,.079,.023,.002);
        slide(steel,0,.058,.073,.010,.015);
        slide(0x283136,0,.048,.055,.008,.022);
        slide(0x8b765f,.004,.009,.067,.009,.027);
        slide(side===1?0x985536:0x596467,-.012,.013,.042,.005,.028);
      }
      // Stitch the centre placket to the jacket profile. Each section
      // shares the existing instanced hardware draw.
      const centre=courses.findIndex(([angle])=>Math.abs(angle-Math.PI)<1e-6)*torsoProfile.length;
      for(let i=0;i<torsoProfile.length-1;i++){
        const a=centre+i,b=a+1;
        const y0=hullPosition.getY(a),y1=hullPosition.getY(b);
        if(y1<.163||y0>.41)continue;
        const z0=hullPosition.getZ(a)*pressureHull.scale.z;
        const z1=hullPosition.getZ(b)*pressureHull.scale.z;
        const midY=.5*(y0+y1),midZ=.5*(z0+z1);
        plate(0x222c31,0,midY,midZ-.001,.022,Math.hypot(y1-y0,z1-z0)+.003,.007,0,0,Math.atan2(z1-z0,y1-y0));
        for(const s of [-1,1])plate(0x938878,s*.012,midY,midZ-.005,.003,.009,.002);
      }
      // Lower sliders follow the pressure layer rather than the belt.
      for(const side of [-1,1]){
        const c=courses.findIndex(([angle])=>Math.abs(angle-(Math.PI-side*2*Math.PI/9))<1e-6);
        const j=c*torsoProfile.length+torsoProfile.findIndex(p=>p.y>.275);
        const x=hullPosition.getX(j),y=hullPosition.getY(j),z=hullPosition.getZ(j)*pressureHull.scale.z;
        const yaw=-side*.625;
        const catchPlate=(finish,depth,w,h,t,offset=0)=>plate(finish,
          x-Math.sin(yaw)*depth, y+offset, z-Math.cos(yaw)*depth+.18*offset,
          w,h,t,side*.04,yaw,-.19);
        catchPlate(black,.005,.091,.047,.018);
        catchPlate(steel,.016,.089,.043,.01);
        catchPlate(black,.023,.067,.026,.007);
        catchPlate(brass,.029,.059,.009,.006,-.003);
      }
      const rear=(c,x,y,z,w,h,d)=>plate(c,x*.92,.38+(y-.34)*.76,.228+(z-.205)*.92,w*.92,h*.76,d*.92,0,Math.PI);
      // Side rails run into two lower belt anchors. They secure the case.
      for(const s of [-1,1]){
        rear(rubber,s*.184,.354,.337,.026,.440,.042);
        rear(steel,s*.184,.354,.359,.009,.390,.007);
        rear(black,s*.164,.165,.343,.076,.058,.034);
        rear(brass,s*.164,.165,.366,.019,.040,.013);
        // Narrow amber catches lock the lower webbing to the frame.
        rear(black,s*.164,.416,.375,.034,.118,.027);
        rear(brass,s*.164,.416,.395,.018,.084,.013);
      }
      // Recessed radiator face. The short ribs read as open cooling slots.
      rear(0x747b77,0,.407,.353,.258,.320,.028);
      rear(black,0,.407,.370,.228,.286,.014);
      for(let i=0;i<6;i++)rear(i%2?0x56605f:0x6b7471,0,.294+i*.043,.387,.166,.006,.006);
      // A low tray holds the earned samples inside the case line.
      rear(black,0,.558,.357,.288,.060,.027);
      rear(steel,0,.526,.376,.286,.010,.010);
      rear(steel,0,.590,.376,.286,.010,.010);
      for(const x of [-.043,.043])rear(0x687270,x,.558,.382,.004,.052,.007);
      const finish=material(new T.MeshStandardMaterial({roughness:.63,metalness:.22}));
      // Keep the rear gauge below the sample tray and clear of the drill.
      plate(steel,0,.186,.362,.200,.062,.021,0,Math.PI);
      plate(black,0,.186,.376,.191,.055,.012,0,Math.PI);
      const packGauge=parts.length;
      for(let i=0;i<4;i++)plate(black,-.063+.042*i,.186,.385,.032,.031,.008,0,Math.PI);
      const fittings=addSuitInstances(jacket,finish,parts,die);
      const unlit=new T.Color(0x162124);
      const full=new T.Color(.105,1.38,1.45);
      const low=new T.Color(1.96,.66,.045);
      const reserve=new T.Color(2.15,.095,.027);
      let last=-1;
      return function displayAir(){
        const percent=oxygenPercent();
        const units=Math.ceil(percent/25);
        const stage=percent<=10&&percent>0?5:units;
        if(last===stage)return;
        last=stage;
        const active=percent<=10?reserve:percent<=25?low:full;
        for(let i=0;i<4;i++){
          const colour=i<units?active:unlit;
          fittings.setColorAt(chestGauge+3-i,colour);
          fittings.setColorAt(packGauge+i,colour);
        }
        fittings.instanceColor.needsUpdate=true;
      };
    }
    showSuitAir=fitHardware();
    showSuitAir();

    // A narrow fitted seam marks the waist seal without a loose raised belt.
    // A curved webbing band follows the lower pressure hull. Use the
    // existing seam draw instead of forcing a box through the cloth.
    const waistWeb=geometry(new T.LatheGeometry([
      new T.Vector2(.232,.105),new T.Vector2(.237,.108),new T.Vector2(.240,.117),
      new T.Vector2(.247,.166),new T.Vector2(.245,.174),new T.Vector2(.239,.176)
    ],32));
    const beltOffset=waistWeb.attributes.position,beltUv=waistWeb.attributes.uv;
    for(let i=0;i<beltOffset.count;i++){
      const x=beltOffset.getX(i),y=beltOffset.getY(i),z=beltOffset.getZ(i);
      const width=1+.01*Math.cos(8*Math.atan2(x,z));
      beltOffset.setXYZ(i,x*width,y-.020*smoothRamp((z-.04)/.135),z*width);
      beltUv.setXY(i,.24+.22*beltUv.getX(i),.37+.9*(y-.12));
    }
    waistWeb.computeVertexNormals();
    const waistWebMaterial=material(new T.MeshStandardMaterial({
      color:0x55504a,map:suitFabricMap,roughness:.94,metalness:0
    }));
    mesh(jacket,waistWeb,waistWebMaterial).scale.z=.82;

    // A rounded rectangular case replaces the former oval shell. The flat
    // faces seat the vent plate and keep the compact pack clear of the arms.
    const supportCaseGeometry = geometry(new T.BoxGeometry(2, 2, 2, 12, 12, 4));
    const supportCasePosition = supportCaseGeometry.attributes.position;
    const supportCaseUV = supportCaseGeometry.attributes.uv;
    const supportCaseTint = new Uint8Array(supportCasePosition.count * 3);
    const caseCorner = 0.31;
    const caseCore = 1 - caseCorner;
    for (let vertex = 0; vertex < supportCasePosition.count; vertex++) {
      const x = supportCasePosition.getX(vertex);
      const y = supportCasePosition.getY(vertex);
      const z = supportCasePosition.getZ(vertex);
      const qx = Math.max(0, Math.abs(x) - caseCore);
      const qy = Math.max(0, Math.abs(y) - caseCore);
      const qz = Math.max(0, Math.abs(z) - caseCore);
      const cornerLength = Math.hypot(qx, qy, qz) || 1;
      const roundedX = qx ? Math.sign(x) * (caseCore + caseCorner * qx / cornerLength) : x;
      const roundedY = qy ? Math.sign(y) * (caseCore + caseCorner * qy / cornerLength) : y;
      const roundedZ = qz ? Math.sign(z) * (caseCore + caseCorner * qz / cornerLength) : z;
      const shoulder = Math.exp(-Math.pow((y - 0.53) / 0.46, 2));
      const lowerTaper = 1 - 0.19 * clamp((-y + 0.08) / 1.08, 0, 1);
      const upperTaper = 1 - 0.125 * smoothRamp((y - 0.30) / 0.70);
      const centreDome = Math.exp(-Math.pow(x / 0.56, 2) - Math.pow((y - 0.02) / 0.72, 2));
      const rear = clamp((z + 0.05) / 1.05, 0, 1);
      const moldedRail = Math.exp(-Math.pow((Math.abs(x) - 0.79) / 0.052, 2)) * rear;

      const backFace = rear;
      // Keep the inset below the fins. Its shallow face follows the atlas panel ratio.
      const serviceShape = Math.max(Math.abs(x) / 0.926, Math.abs(y + 0.417) / 0.347);
      const serviceFace = (1 - smoothRamp((serviceShape - 0.72) / 0.055)) * backFace;
      const softenedX = roundedX * lowerTaper * upperTaper * (1 - 0.083 * serviceFace);
      const softenedY = roundedY;
      const softenedZ = roundedZ
        * (1 + 0.055 * shoulder + 0.035 * centreDome + 0.018 * moldedRail);
      const sideRail = Math.exp(-Math.pow((Math.abs(x) - 0.77) / 0.065, 2)) * backFace;
      const panelEdge = Math.exp(-Math.pow((Math.abs(x) - 0.78) / 0.045, 2)) * backFace;
      const panelTop = Math.exp(-Math.pow((y - 0.51) / 0.045, 2)) * backFace
        * Math.exp(-Math.pow(x / 0.83, 8));
      const panelBottom = Math.exp(-Math.pow((y + 0.51) / 0.045, 2)) * backFace
        * Math.exp(-Math.pow(x / 0.83, 8));
      const topJoin = Math.exp(-Math.pow((y - 0.74 + 0.10 * Math.abs(x)) / 0.09, 2)) * backFace;
      const lowerScuff = clamp((-y - 0.10) / 0.9, 0, 1) * backFace;
      const serviceField = Math.exp(-Math.pow(x / 0.58, 4) - Math.pow((y + 0.417) / 0.46, 6)) * backFace;
      const loadRib = Math.exp(-Math.pow((Math.abs(x) - 0.34) / 0.055, 2))
        * Math.exp(-Math.pow((y + 0.04) / 0.78, 4)) * backFace;
      // Shallow channels carry the shoulder webbing down into the pack frame.
      // The raised outer lips keep the channels legible in a three-quarter view.
      const harnessBed = Math.exp(-Math.pow((Math.abs(x) - 0.54) / 0.060, 2))
        * Math.exp(-Math.pow((y - 0.025) / 0.77, 4)) * backFace;
      const harnessLip = Math.exp(-Math.pow((Math.abs(x) - 0.625) / 0.043, 2))
        * Math.exp(-Math.pow((y - 0.02) / 0.78, 4)) * backFace;
      const loadCrown = Math.exp(-Math.pow((y - 0.55) / 0.065, 2))
        * Math.exp(-Math.pow(x / 0.78, 8)) * backFace;
      // Form a shallow inset hatch in the existing shell vertices. The raised
      // lip and darker gasket remain readable at the current mesh density.
      const serviceLip = Math.exp(-Math.pow((serviceShape - 0.78) / 0.035, 2)) * backFace;
      const serviceGasket = Math.exp(-Math.pow((serviceShape - 0.84) / 0.02, 2)) * backFace;
      const panelFastener = Math.exp(-Math.pow((Math.abs(x) - 0.61) / 0.035, 2)
        - Math.pow((Math.abs(y + 0.417) - 0.205) / 0.035, 2)) * backFace;
      // Keep the rest of the case on a single light area of the atlas.
      // The two 4 x 12 side faces share the helmet vent and fastener strip.
      // Keep the white enamel sample for the rest of the case.
      if (vertex < 2 * 5 * 13) {
        supportCaseUV.setXY(vertex, (31 + z * 11) / 256, 1 - (62 - y * 30) / 384);
      } else supportCaseUV.setXY(vertex, 22.5 / 256, 1 - 50.5 / 384);
      const contactShadow = Math.min(1, 0.95 * panelEdge + 0.64 * panelTop + 0.70 * panelBottom);
      const edgeAO = Math.min(0.43, 0.17 * sideRail + 0.14 * topJoin + 0.10 * panelEdge
        + 0.03 * panelTop + 0.04 * panelBottom);
      const caseShade = 0.055 * serviceField + 0.065 * loadRib + 0.090 * harnessBed
        + 0.105 * contactShadow + 0.12 * serviceGasket + 0.035 * serviceFace;
      const caseDepth = 0.014 * serviceLip - 0.014 * serviceFace
        + 0.009 * sideRail + 0.006 * panelTop + 0.006 * panelBottom
        - 0.006 * harnessBed + 0.005 * harnessLip + 0.004 * loadCrown;
      supportCasePosition.setXYZ(vertex, softenedX, softenedY, softenedZ + caseDepth);
      supportCaseTint[vertex * 3] = Math.max(0, Math.min(255, Math.round(255 * (0.97 - edgeAO - caseShade + 0.034 * lowerScuff
        + 0.015 * serviceLip + 0.035 * panelFastener))));
      supportCaseTint[vertex * 3 + 1] = Math.max(0, Math.min(255, Math.round(255 * (0.97 - edgeAO - caseShade * 0.77 + 0.006 * lowerScuff
        + 0.02 * serviceLip + 0.035 * panelFastener))));
      supportCaseTint[vertex * 3 + 2] = Math.max(0, Math.min(255, Math.round(255 * (0.965 - edgeAO - caseShade * 0.52 - 0.030 * lowerScuff
        + 0.02 * serviceLip + 0.045 * panelFastener + 0.012 * serviceFace + 0.012 * loadCrown))));
    }
    supportCasePosition.needsUpdate = true;
    supportCaseGeometry.setAttribute('color', new T.BufferAttribute(supportCaseTint, 3, true));
    supportCaseGeometry.computeVertexNormals();
    compactSuitNormals(supportCaseGeometry);
    // Give the service cover its own UV seam. Share the original normals
    // across the seam so light stays continuous. Keep one indexed draw.
    {
      const index = supportCaseGeometry.index.array;
      const panel = new Map();
      const rearStart = supportCasePosition.count - 2 * 13 * 13;
      const rearEnd = rearStart + 13 * 13;
      function panelPoint(i) {
        if (i < rearStart || i >= rearEnd) return false;
        const col = (i - rearStart) % 13, row = Math.floor((i - rearStart) / 13);
        return col >= 2 && col <= 10 && row >= 7 && row <= 10;
      }
      for (let i = 0; i < index.length; i += 3) {
        if (!panelPoint(index[i]) || !panelPoint(index[i+1]) || !panelPoint(index[i+2])) continue;
        for (let j = i; j < i + 3; j++) {
          const src = index[j];
          if (!panel.has(src)) panel.set(src, supportCasePosition.count + panel.size);
          index[j] = panel.get(src);
        }
      }
      for (const [name, attr] of Object.entries(supportCaseGeometry.attributes)) {
        const n = attr.itemSize;
        const array = new attr.array.constructor(attr.array.length + n * panel.size);
        array.set(attr.array);
        for (const [src, dst] of panel) {
          if (name === 'uv') {
            const u = ((src - rearStart) % 13 - 2) / 8;
            const v = (Math.floor((src - rearStart) / 13) - 7) / 3;
            array[dst * 2] = (1 + 126 * u) / 256;
            array[dst * 2 + 1] = 1 - (199 + 56 * v) / 384;
          } else {
            for (let c = 0; c < n; c++) array[dst*n+c] = attr.array[src*n+c];
          }
        }
        supportCaseGeometry.setAttribute(name, new T.BufferAttribute(array, n, attr.normalized));
      }
    }
    const supportCaseMaterial = material(suitShell.clone());
    supportCaseMaterial.vertexColors = true;
    supportCaseMaterial.roughness = 0.74;
    supportCaseMaterial.metalness = 0.025;
    const supportCase = mesh(jacket, supportCaseGeometry, supportCaseMaterial, 0, 0.38, 0.228);
    supportCase.scale.set(0.210, 0.254, 0.126);

    // Keep the internal tanks under the fitted ivory shell.
    const bottleGeometry = geometry(new T.CylinderGeometry(0.052, 0.058, 0.24, 10));
    const bottles = new T.InstancedMesh(bottleGeometry, packDark, 2);
    const bottleTransform = new T.Object3D();
    for (let i = 0; i < 2; i++) {
      bottleTransform.position.set(i ? 0.155 : -0.155, 0.35, 0.260);
      bottleTransform.rotation.z = i ? -0.06 : 0.06;
      bottleTransform.scale.set(.48,.68,.50);
      bottleTransform.updateMatrix();
      bottles.setMatrixAt(i, bottleTransform.matrix);
    }
    bottles.instanceMatrix.needsUpdate = true;
    jacket.add(bottles);
    // Keep the torso, helmet artwork, limbs and drill in separate
    // approach frames. An already landed save still builds in one pass.
    if(split)yield;
    // Pressure helmet, soft neck seal and curved coated visor.
    // Flexible neck seal flares into the shoulder yoke.
    // The lower lip rolls over the curved shoulder opening. The first
    // ring is buried in the coat. The return keeps the edge continuous
    // where the raised harness crosses the collar on either side.
    const neckRings=[
      [.208,.654,0x514e46],[.241,.665,0x6e6a60],[.249,.675,0xd2c8b8],
      [.248,.688,0xe4dac3],[.230,.695,0xb9b2a2],[.226,.701,0x535354],
      [.225,.708,0xb1a99a],[.216,.715,0xb9af9d],[.204,.715,0x3e4040],
      [.194,.718,0x292f30],[.202,.722,0x4e5251],[.202,.729,0x515453],
      [.186,.734,0x242c30],[.184,.737,0x1e2629],[.192,.742,0x464849],
      [.191,.748,0x474b4c],[.177,.752,0x20282b],[.179,.758,0x252b2c],
      [.187,.762,0x474c4f],[.184,.768,0x55595b],[.174,.772,0x1d2426],
      [.169,.786,0x282d30],[.164,.824,0x141a1b]];
    const neckSeal=geometry(new T.LatheGeometry(neckRings.map(([r,y])=>new T.Vector2(.87*r,.6975+(y-.675)*(y < .675 ? .82 : .68))),32));
    const neckPosition=neckSeal.attributes.position;
    const neckTints=new T.Uint8BufferAttribute(new Uint8Array(3*neckPosition.count),3,true);
    const lockTint=new T.Color();
    for(let i=0;i<neckPosition.count;i++){
      const fitted=smoothRamp((.73-neckPosition.getY(i))/.048);
      const z=neckPosition.getZ(i),y=neckPosition.getY(i);
      const rib=i%neckRings.length,station=Math.floor(i/neckRings.length);
      lockTint.setHex(neckRings[rib][2]);
      const key=rib<8&&(station+2)%8===0;
      if(key)lockTint.multiplyScalar(.44);
      neckTints.setXYZ(i,lockTint.r,lockTint.g,lockTint.b);
      neckPosition.setZ(i,z*(1-.072*fitted));
      neckPosition.setY(i,y+Math.min(0,z)*.30*fitted);
    }
    neckSeal.setAttribute('color',neckTints);
    neckSeal.computeVertexNormals();
    const collarFinish=material(new T.MeshStandardMaterial({vertexColors:true,roughness:.66,metalness:.09}));
    // Inset guard at the chest. Sample the fitted pressure hull, then
    // turn both edges back below the fabric. The rim shares the collar draw.
    function breastplate(){
      const pos=[],tex=[],indices=[],tints=[],surface=[];
      const heights=[0,.035,.073,.098,.119,.14,.175,.24,.40,.52,.63,.71,.79,.84,.91,.96,1];
      const angles=[-.579,-.553,-.54,-.52,-.493,-.46,-.374,-.27,-.18,-.135,-.09,0,
        .09,.135,.18,.27,.374,.46,.493,.52,.54,.553,.579];
      const cols=angles.length;
      const shade=new T.Color();
      function coordinate(column,row,t,axis){
        const index=column*torsoProfile.length+row;
        return lerp(hullPosition.array[3*index+axis],hullPosition.array[3*(index+1)+axis],t);
      }
      for(let i=0;i<heights.length;i++){
        const v=heights[i];
        for(let j=0;j<cols;j++){
          const u=angles[j],q=Math.abs(u),theta=Math.PI-u;
          const low=.516+.031*smoothRamp((.31-q)/.19)+.037*smoothRamp((q-.40)/.15);
          const y=lerp(low,.708+.016*q,v);
          const row=torsoProfile.findIndex(p=>p.y>y)-1;
          const t=(y-torsoProfile[row].y)/(torsoProfile[row+1].y-torsoProfile[row].y);
          const c=courses.findIndex(a=>a[0]>theta)-1;
          const s=(theta-courses[c][0])/(courses[c+1][0]-courses[c][0]);
          const x=lerp(coordinate(c,row,t,0),coordinate(c+1,row,t,0),s);
          const z=lerp(coordinate(c,row,t,2),coordinate(c+1,row,t,2),s);
          const verticalEdge=Math.min(i,heights.length-1-i);
          const lateralEdge=Math.min(j,cols-1-j);
          const edge=Math.min(verticalEdge,lateralEdge);
          const inner=(i===4||j===4||j===cols-5)&&edge>=4;
          const emboss=1-smoothRamp((q-.296)/.114);
          const keyway=Math.exp(-Math.pow((q-.374)/.037,2))*smoothRamp((v-.17)/.15);
          const seat=Math.exp(-Math.pow((v-.40)/.21,4))*emboss;
          const offset=edge===0?.002:edge===1?.005:edge===2?.009:edge===3?.012:inner?.009:.014+.003*emboss;
          const bevelY=i===0?.004:i===1?.002:i===heights.length-1?.006:i===heights.length-2?-.002:0;
          const sealLap=.020*smoothRamp((v-.32)/.48)*(1-smoothRamp((v-.84)/.16));
          surface.push(x,y,z);
          pos.push(x+offset*Math.sin(u),y+bevelY,.005+.82*z-offset*Math.cos(u)-sealLap+.004*keyway+.003*seat);
          tex.push(.5+u*.77,v);
          shade.setHex(edge<2?0x383936:edge===2?0xbab4a7:inner?0xa89d8c:edge===3?0xf3ebdc:0xdcd4c3);
          const age=.96+.033*Math.cos(38*u-7*v)-.28*smoothRamp((v-.74)/.20)-.30*keyway-.12*seat;
          tints.push(255*shade.r*age,255*shade.g*age,255*shade.b*age);
          const a=i*cols+j;
          if(i&&j)indices.push(a-cols-1,a-1,a-cols,a-1,a,a-cols);
        }
      }
      const perimeter=[];
      for(let j=0;j<cols;j++)perimeter.push((heights.length-1)*cols+j);
      for(let i=heights.length-2;i>=0;i--)perimeter.push(i*cols+cols-1);
      for(let j=cols-2;j>=0;j--)perimeter.push(j);
      for(let i=1;i<heights.length-1;i++)perimeter.push(i*cols);
      const backStart=pos.length/3;
      shade.setHex(0x292d2e);
      for(const vertex of perimeter){
        const k=vertex*3;
        pos.push(surface[k],surface[k+1],.82*surface[k+2]+.002);
        tex.push(tex[vertex*2],tex[vertex*2+1]);
        tints.push(255*shade.r,255*shade.g,255*shade.b);
      }
      for(let i=0;i<perimeter.length;i++){
        const next=(i+1)%perimeter.length;
        const a=perimeter[i],b=perimeter[next],c=backStart+i,d=backStart+next;
        indices.push(a,c,b,b,c,d);
      }
      // Recessed mission pin. Sample each corner on the jacket so
      // the brushed lip and the inlaid horizon turn with the chest.
      const plate=new T.Color();
      function badgePoint(u,v,lift,tone){
        const j=angles.findIndex(a=>a>u)-1,i=heights.findIndex(a=>a>v)-1;
        const s=(u-angles[j])/(angles[j+1]-angles[j]),t=(v-heights[i])/(heights[i+1]-heights[i]);
        const k=3*(i*cols+j),l=k+3*cols;
        const n=pos.length/3;
        for(let axis=0;axis<3;axis++){
          const a=k+axis,b=l+axis;
          pos.push(lerp(lerp(pos[a],pos[a+3],s),lerp(pos[b],pos[b+3],s),t)-(axis===2?lift:0));
        }
        tex.push(.5+u*.77,v);
        plate.setHex(tone);
        tints.push(255*plate.r,255*plate.g,255*plate.b);
        return n;
      }
      const outline=[[-1,-.54],[-.79,-1],[0,-1],[.79,-1],[1,-.54],[1,.54],[.79,1],[0,1],[-.79,1],[-1,.54]];
      let previous;
      for(const [scale,lift,tone] of [[1,.001,0x393734],[.95,.006,0x8a8479],[.855,.009,0xd8cdb9],[.77,.007,0x262c2c],[.69,.008,0x30393c]]){
        const loop=outline.map(([x,y])=>badgePoint(x*.242*scale,.419+y*.136*scale,lift,tone));
        if(previous)for(let i=0;i<loop.length;i++){
          const j=(i+1)%loop.length;
          indices.push(previous[i],loop[i],previous[j],previous[j],loop[i],loop[j]);
        }
        previous=loop;
      }
      const center=badgePoint(0,.419,.008,0x30393c);
      for(let i=0;i<previous.length;i++)indices.push(previous[i],center,previous[(i+1)%previous.length]);
      function inlay(points,tone){
        const ids=points.map(([x,y])=>badgePoint(x,.415+y,.011,tone));
        for(let i=1;i+1<ids.length;i++)indices.push(ids[0],ids[i+1],ids[i]);
      }
      inlay([[-.134,-.038],[.134,-.038],[.125,-.012],[-.125,-.012]],0xe7dbbf);
      inlay(Array.from({length:11},(_,i)=>[.06*Math.cos(i*Math.PI/10),.009+.058*Math.sin(i*Math.PI/10)]),0xdb6624);
      const section=geometry(new T.BufferGeometry());
      section.setIndex(indices);
      section.setAttribute('position',new T.Float32BufferAttribute(pos,3));
      section.setAttribute('color',new T.Uint8BufferAttribute(tints,3,true));
      section.setAttribute('uv',new T.Float32BufferAttribute(tex,2));
      section.computeVertexNormals();
      return section;
    }
    mesh(jacket,joinIndexed([neckSeal,breastplate()]),collarFinish,0,0,-.005);
    suitRing(jacket, 0.15, 0.017, hoseMat, 0, 0.769, -0.005, 1, 1);
    suitRing(jacket, 0.165, 0.005, portMat, 0, 0.737, -0.005, 1, 1);
    // Scale around the collar datum, keeping the seal joined as the torso pivots.
    const collarPivot=.8, helmetBase=.728;
    const helmet=group(torso,0,helmetBase-collarPivot*.621,0);
    helmet.scale.set(.472,.621,.570);
    // A single shell print wraps the crown, rear air manifold and visor
    // hinges. On the sphere the rear is u=.25 and the visor is at u=.75.
    const shellPrint=document.createElement('canvas');
    // Keep the small atlas on phones. Double the sampling density for
    // desktop inspection without another texture or material.
    const density=mobile?1:2;
    shellPrint.width=256*density;shellPrint.height=384*density;
    const cap=shellPrint.getContext('2d');
    cap.scale(density,density);
    const baseCoat=cap.createLinearGradient(0,0,0,128);
    baseCoat.addColorStop(0,'#d9d5ca');
    baseCoat.addColorStop(.18,'#eeeadf');
    baseCoat.addColorStop(.52,'#e7e2d6');
    baseCoat.addColorStop(.78,'#d6d0c3');
    baseCoat.addColorStop(1,'#b0a99b');
    cap.fillStyle=baseCoat;cap.fillRect(0,0,256,128);
    // Fine seams follow the pressure shell. Their light and shadow stay
    // close in value so the joins read as molded panels.
    for(const edge of [25,101]){
      cap.fillStyle='rgba(255,250,237,.25)';cap.fillRect(0,edge,256,.55);
      cap.fillStyle='rgba(67,64,58,.12)';cap.fillRect(0,edge+1,256,.7);
    }
    // Fine mineral dust and small handling marks break up the enamel.
    for(let i=0;i<72;i++){
      const x=(i*73+19)%256,y=8+(i*37)%112;
      cap.fillStyle=i%4?'rgba(94,78,59,.055)':'rgba(255,250,237,.16)';
      cap.fillRect(x,y,i%5===0?1.4:.75,.7);
    }
    // Fine printed joints mark the service panels. The shallow, low-contrast
    // ink follows the shell and leaves the molded plates to define the edges.
    cap.save();
    cap.lineJoin='round';cap.lineCap='round';
    function enamelJoin(path){
      for(const [dy,width,colour] of [[.30,.50,'rgba(255,252,248,.25)'],[0,.34,'rgba(60,47,37,.14)']]){
        cap.beginPath();
        for(const [i,[x,y]] of path.entries())i?cap.lineTo(x,y+dy):cap.moveTo(x,y+dy);
        cap.lineWidth=width;cap.strokeStyle=colour;cap.stroke();
      }
    }
    for(const x of [0,128,256]){
      enamelJoin([[x-24,4],[x-23,23],[x-18,31],[x-18,39],[x-28,54],[x-28,77],[x-19,92],[x+15,96],[x+19,89]]);
      enamelJoin([[x-14,47],[x-8,41],[x+10,41],[x+17,50],[x+17,75],[x+10,81],[x-10,81],[x-14,75],[x-14,47]]);
      for(const [u,v] of [[-9,46],[10,46],[-10,76],[10,76]]){
        cap.fillStyle='rgba(69,62,53,.56)';
        cap.beginPath();cap.arc(x+u,v,.72,0,Math.PI*2);cap.fill();
        cap.fillStyle='rgba(245,236,217,.78)';cap.fillRect(x+u-.35,v-.30,.55,.38);
      }
      cap.fillStyle='rgba(38,43,44,.56)';
      for(let row=0;row<3;row++)cap.fillRect(x-4,65+2*row,8,.55);
      cap.fillStyle='rgba(165,83,41,.58)';cap.fillRect(x-4.5,50,9,1.05);
    }
    enamelJoin([[163,16],[170,24],[180,31],[204,31],[214,24],[221,16]]);
    enamelJoin([[152,88],[165,98],[180,104],[204,104],[219,98],[232,88]]);
    cap.restore();

    // The helmet, pressure sleeves and two pieces of equipment share a
    // single mip chain. Each strip has a gutter for minified views.
    function equipmentUV(geo,top,bottom,left=0,right=256,flipU=false){
      const uv=geo.attributes.uv;
      for(let k=0;k<uv.count;k++){
        const u=flipU?1-uv.getX(k):uv.getX(k);
        uv.setXY(k,(left+(right-left)*u)/256,
          1-(bottom+(top-bottom)*uv.getY(k))/384);
      }
      return geo;
    }
    {
      const rng=seeded(45117);
      function bar(c,x,y,w,h){cap.fillStyle=c;cap.fillRect(x,y,w,h);}
      function rivet(x,y){
        bar('#413c35',x-1,y-1,3,3);bar('#e6dcc7',x-1,y-1,2,1);
      }
      function roundedPanel(x,y,w,h,r){
        cap.beginPath();
        cap.moveTo(x+r,y);cap.lineTo(x+w-r,y);cap.quadraticCurveTo(x+w,y,x+w,y+r);
        cap.lineTo(x+w,y+h-r);cap.quadraticCurveTo(x+w,y+h,x+w-r,y+h);
        cap.lineTo(x+r,y+h);cap.quadraticCurveTo(x,y+h,x,y+h-r);
        cap.lineTo(x,y+r);cap.quadraticCurveTo(x,y,x+r,y);cap.closePath();
      }
      // The recessed service covers share the existing colour atlas.
      // Wrap the left hinge plate across both ends of the print.
      const stone=cap.createLinearGradient(0,36,0,92);
      stone.addColorStop(0,'#e4dfd3');stone.addColorStop(.55,'#c7c2b6');stone.addColorStop(1,'#aba598');
      function plate(x,y,w,h,r,fill){
        roundedPanel(x,y,w,h,r);cap.fillStyle=fill;cap.fill();
      }
      function trim(cx,y,w,h){
        const x=cx-w/2;
        plate(x-1,y-1,w+2,h+2,4,'#77766e');
        plate(x-.5,y+.5,w+1,h+1,4,'#f6f0e3');
        plate(x,y,w,h,3.5,stone);
        for(const dx of [2.6,w-2.6])for(const dy of [3,h-3]){
          plate(x+dx-1,y+dy-1,2,2,1,'#565852');
          bar('#b6afa0',x+dx-.7,y+dy-.45,1.4,.65);
        }
      }
      // The side print stays quiet under the raised ivory cheek panels.
      // Keep a small service witness mark on the rear-facing strip.
      for(const cx of [0,128,256]){
        plate(cx-5,52,10,1.2,1,'rgba(72,73,67,.28)');
        plate(cx-3,55,6,1.0,1,'rgba(255,248,232,.40)');
      }
      // A broken orange band locates the rear service port. The slats
      // below it are formed in the same mesh as the visor fittings.
      for(const x of [16,89]){
        bar('#994724',x,35,23,4);
        bar('#d67640',x,35,23,.8);
        for(let i=0;i<3;i++)bar('#f1e7d5',x+5*i,35,.8,4);
      }
      for(const x of [31,97]){
        trim(x,46,11,32);
        for(let y=52;y<73;y+=3.5){
          bar('#f4ebdc',x-3.5,y+.7,7,1.6);
          bar('#55574f',x-3.5,y,7,1.5);
        }
      }
      // The pack body reads a single neutral texel here. Keep this
      // enamel reference clear of both the grille bevel and the fasteners.
      bar('#fffdf3',21,49,3,3);
      trim(64,35,39,48);
      plate(49,39,30,11,2,'#565b58');
      plate(50,40,28,9,1.5,'#252d2f');
      bar('#f0ede1',52,42,8,5);
      bar('#bb522b',52,42,2,5);
      for(const y of [42,44,46])bar('#a5a69d',62,y,y===44?9:13,.8);
      plate(49,52,30,23,2,'#303739');
      plate(50,53,28,21,1.5,'#151e21');
      // The touch profile bakes the louvres into this same print.
      if(mobile)for(let y=54;y<74;y+=4){
        bar('#575d5a',51,y,26,2);
        bar('#a9a99e',51,y,26,.8);
      }
      bar('#776e62',59,77,10,2);
      bar('#cb5c2d',60,77,8,1.5);
      // Each sleeve and trouser section has a full wrap on the existing
      // equipment print. The raised edge catches light from the bump map.
      function textile(row,h){
        cap.drawImage(fabricCanvas,0,81,256,72,0,row,256,h);
        cap.save();
        cap.beginPath();cap.rect(0,row,256,h);cap.clip();
        cap.translate(0,row);
        cap.fillStyle='rgba(46,42,39,.065)';cap.fillRect(0,0,256,h);
        cap.fillStyle='rgba(31,29,25,.09)';
        for(let i=0;i<256;i+=1.25)cap.fillRect(i,0,.35,h);
        for(let i=0;i<h;i+=1.25)cap.fillRect(0,i,256,.35);
      }
      function lap(path,weight=1){
        cap.save();
        cap.lineJoin='round';
        const p=new Path2D(path);
        function draw(tone,width){cap.strokeStyle=tone;cap.lineWidth=width*weight;cap.stroke(p);}
        draw('rgba(41,34,27,.27)',4.2);
        draw('rgba(22,18,15,.78)',1.72);
        draw('rgba(64,51,41,.80)',.52);
        cap.translate(.83,-.38);
        draw('rgba(255,245,222,.92)',.79);
        cap.translate(.84,-.42);
        cap.setLineDash([1.14,.71]);draw('rgba(255,232,187,.96)',.73);
        cap.restore();
      }
      function dart(x,y,v,w,rotation,alpha){
        cap.save();cap.translate(x,y);cap.rotate(rotation);cap.scale(v,w);
        const r=cap.createRadialGradient(0,0,0,0,0,1);
        r.addColorStop(0,'rgba(13,10,8,'+alpha+')');
        r.addColorStop(.34,'rgba(38,31,26,'+alpha*.64+')');
        r.addColorStop(1,'rgba(59,51,42,0)');
        cap.fillStyle=r;cap.fillRect(-1,-1,2,2);
        cap.restore();
      }
      function abrasion(x,y,w,h){
        for(let i=0;i<100;i++){
          const u=x+w*(rng()+rng()-1)*.5,v=y+h*(rng()+rng()-1)*.5;
          bar(i%3?'rgba(105,74,48,.26)':'rgba(255,218,154,.34)',u,v,.4+1.2*rng(),.5);
        }
      }
      textile(128,70);
      lap('M93 -2 Q103 17 99 29 L86 61 L89 73');
      lap('M163 -2 Q153 17 157 29 L170 61 L167 73');
      lap('M99 29 Q128 25 157 29',.81);
      lap('M42 2 L45 37 Q36 52 32 66 M213 6 L211 37 Q214 49 223 68',.85);
      dart(74,42,27,2.2,.22,.36);dart(182,43,26,1.4,-.20,.39);
      dart(88,53,21,1.8,-.30,.43);dart(173,54,17,1.5,.22,.43);
      dart(128,44,34,1.1,.26,.28);
      abrasion(125,40,50,26);
      cap.restore();
      for(let i=0;i<1450;i++){
        const x=Math.floor(rng()*256),y=Math.floor(rng()*256);
        const wear=i%2?'rgba(65,34,17,.18)':'rgba(245,233,210,.22)';
        const length=1+2*rng();
        bar(wear,x,y,length,.8);
      }
      // Compact the pack print into one inset radiator and service strip.
      cap.save();
      const caseWash = cap.createLinearGradient(0, 198, 0, 256);
      caseWash.addColorStop(0, '#e5e0d4');caseWash.addColorStop(.48, '#d4d0c4');
      caseWash.addColorStop(1, '#aaa69c');
      cap.fillStyle = caseWash;cap.fillRect(0, 198, 128, 58);
      roundedPanel(26, 207, 76, 43, 6);cap.fillStyle = '#7b7d75';cap.fill();
      roundedPanel(29, 210, 70, 37, 4);cap.fillStyle = caseWash;cap.fill();
      roundedPanel(32, 213, 64, 31, 4);cap.fillStyle = '#3a4445';cap.fill();
      roundedPanel(34, 215, 60, 27, 3);cap.fillStyle = '#192326';cap.fill();
      for (let y = 218; y < 239; y += 4) {
        bar('#131b1e', 38, y, 52, 2.4);bar('#8a9691', 38, y + 2.4, 52, .8);
        for (let x = 41; x < 88; x += 6) bar('#303a3b', x, y + .4, 1.6, 1.5);
      }
      for (const x of [21, 102]) for (const y of [213, 238]) {
        roundedPanel(x, y, 5, 8, 1.5);cap.fillStyle = '#313a3a';cap.fill();
        bar('#b85e32', x + 1.5, y + 1.5, 2, 5);
      }
      // The drill print uses graphite panels, short vents, and one amber index.
      const driveWash = cap.createLinearGradient(0, 198, 0, 256);
      driveWash.addColorStop(0, '#414b4d');driveWash.addColorStop(.52, '#293235');
      driveWash.addColorStop(1, '#171f22');
      cap.fillStyle = driveWash;cap.fillRect(128, 198, 128, 58);
      for (const x of [130, 194]) {
        roundedPanel(x + 2, 202, 55, 50, 6);cap.fillStyle = '#65706e';cap.fill();
        roundedPanel(x + 4, 204, 51, 46, 5);cap.fillStyle = driveWash;cap.fill();
        roundedPanel(x + 9, 210, 42, 31, 4);cap.fillStyle = '#202a2d';cap.fill();
        for (let y = 213; y < 237; y += 4) {
          bar('#11191c', x + 13, y, 34, 2);bar('#89938f', x + 13, y + 2, 34, .7);
        }
        bar('#b45c32', x + 10, 245, 12, 2);
        bar('#78817d', x + 25, 245, 25, 1.5);
        for (const y of [207, 246]) for (const dx of [5, 50]) rivet(x + dx, y);
      }
      cap.restore();
      textile(256,69);
      // Shallow, paired knee-panel seams sit below the cargo pocket.
      lap('M43 52 Q63 59 87 56 M169 56 Q193 59 213 52',.58);
      lap('M46 55 Q65 62 87 59 M169 59 Q191 62 210 55',.42);
      lap('M79 -1 C74 16 82 36 92 45 L92 70');
      lap('M47 -2 L47 21 Q46 32 30 38 L19 44 L14 73',.87);
      lap('M165 -2 L168 26 Q168 40 156 46 L158 70');
      lap('M213 -2 Q219 24 209 36 L199 73');
      lap('M92 46 Q118 38 156 46 M47 27 L9 35 L-3 35 M259 35 L209 36',.88);
      dart(127,12,36,2.2,-.22,.34);dart(117,21,25,1.8,.24,.27);
      dart(102,52,33,2.6,-.17,.43);dart(152,56,33,1.6,.23,.34);
      dart(193,44,17,2,-.17,.43);dart(219,55,33,1.5,.19,.28);
      dart(56,45,24,2,-.19,.46);dart(29,19,23,1.6,.28,.39);
      abrasion(156,48,44,28);
      // Close-woven flap and twill edge on the cargo pockets.
      bar('#b9b3a3',178,10,28,35);
      bar('#e9e4db',179,11,26,33);bar('#807666',179,19,26,2);
      bar('#c9c2b2',180,22,24,21);
      lap('M181 13 L181 41 L203 41 L203 13 M181 17 L203 17',.86);
      bar('#3d3531',179,21.3,26,1.25);bar('#efe2c9',179,19.1,26,.62);
      bar('#413a36',195,22,1,19);bar('#faf0d2',196,22,.8,19);
      for(let i=0;i<27;i++)bar('rgba(44,33,26,.18)',181+i*.83,22,.28,18);
      cap.restore();
      textile(325,59);
      lap('M55 -2 Q61 20 49 33 L43 62 M193 -3 Q197 25 207 32 L214 62');
      lap('M88 -4 Q75 16 90 26 Q103 36 99 65 M165 -4 Q175 16 161 26 Q151 36 160 65',.84);
      lap('M49 33 Q17 24 -5 25 M260 25 L207 32 M90 26 Q112 31 161 26',.82);
      dart(31,18,25,3,-.28,.48);dart(77,32,22,1.9,.28,.35);
      dart(117,34,26,1.8,-.16,.36);dart(153,31,27,2.2,.26,.48);
      dart(217,23,22,1.4,-.28,.38);dart(215,37,29,2,.28,.4);
      abrasion(89,40,88,32);abrasion(188,45,70,22);
      // Two low-contrast stitch runs bind the lower-leg cloth above the boot.
      lap('M4 51 Q64 54 128 52 Q192 50 252 53',.58);
      lap('M5 54 Q64 57 128 55 Q192 53 251 56',.42);
      // A few short scuffs catch on the outer cuff without changing its dye.
      cap.save();
      cap.lineCap='round';
      for(const [x,y,length,angle] of [[43,46,2.5,.12],[48,48,1.8,-.09],[207,45,2.2,.1],[213,48,1.6,-.08]]){
        cap.strokeStyle=(x+y)%2?'rgba(96,73,52,.19)':'rgba(236,219,184,.22)';
        cap.lineWidth=.42;
        cap.beginPath();
        cap.moveTo(x,y);
        cap.lineTo(x+length*Math.cos(angle),y+length*Math.sin(angle));
        cap.stroke();
      }
      cap.restore();
      cap.restore();
    }
    const shellMap=texture(new T.CanvasTexture(shellPrint));
    shellMap.wrapS=T.RepeatWrapping;
    shellMap.colorSpace=T.SRGBColorSpace;
    supportCaseMaterial.map=shellMap;
    supportCaseMaterial.needsUpdate=true;
    // Sculpt the pressure shell into a rounded crown, cheek volume and
    // tapered chin. Keep the collar seat and crown datum on the existing rig.
    const helmetProfileAnchors=[
      [-.995,.065],[-.965,.245],[-.900,.465],[-.790,.655],
      [-.620,.790],[-.380,.890],[-.080,.940],[.250,.960],
      [.520,.910],[.720,.800],[.870,.610],[.960,.340],[.995,.055]
    ];
    const helmetProfileCurve=new T.CatmullRomCurve3(
      helmetProfileAnchors.map(function(point){return new T.Vector3(point[1],point[0],0);}),
      false,'centripetal'
    );
    const helmetRows=helmetProfileCurve.getPoints(mobile?16:20).map(function(point){return [point.y,point.x];});
    function helmetRadiusAt(y){
      for(let row=0;row<helmetRows.length-1;row++){
        const a=helmetRows[row],b=helmetRows[row+1];
        if(y<=b[0])return lerp(a[1],b[1],clamp((y-a[0])/(b[0]-a[0]),0,1));
      }
      return helmetRows[helmetRows.length-1][1];
    }
    function helmetTextureV(y){
      for(let row=0;row<helmetRows.length-1;row++){
        const a=helmetRows[row],b=helmetRows[row+1];
        if(y<=b[0])return (row+clamp((y-a[0])/(b[0]-a[0]),0,1))/(helmetRows.length-1);
      }
      return 1;
    }
    function helmetSurfacePoint(y,angle,lift){
      const front=Math.max(0,-Math.cos(angle));
      const side=Math.abs(Math.sin(angle));
      const chin=smoothRamp((-y-.52)/.34)*Math.pow(front,6);
      const jawGuard=.105*smoothRamp((-y-.60)/.31)*Math.pow(side,4);
      const crown=smoothRamp((y-.66)/.19);
      const exponent=2+1.12*crown;
      const sin=Math.sin(angle),cos=Math.cos(angle);
      const sx=Math.sign(sin)*Math.pow(Math.abs(sin),2/exponent);
      const cz=Math.sign(cos)*Math.pow(Math.abs(cos),2/exponent);
      const radius=helmetRadiusAt(y)+lift+jawGuard;
      return [radius*sx*(1-.055*chin*front),y,
        radius*cz*(1+.14*chin)];
    }
    // A single flexible supply line connects the equipment case to the
    // helmet. Both hard collars and all the rubber ribs share this draw.
    const supplyStart=new T.Vector3(0, supportCase.position.y+supportCase.scale.y-.014,
      (supportCase.position.z+.081)*jacket.scale.z);
    const supplyHeight=-.345;
    const supplyEnd=new T.Vector3(0,1.09+.285*supplyHeight,
      .30*helmetRadiusAt(supplyHeight)-.039).multiply(helmet.scale);
    const pressureLine=(function(){
      const rings=[[0,.045,0x273037],[.036,.045,0x444b50],[.054,.043,0x89908b],
        [.074,.041,0x443d39],[.086,.036,0x866145],[.105,.031,0x32383a]];
      const ribs=mobile?9:13, around=mobile?7:9;
      for(let i=0;i<ribs;i++){
        const t=.11+.755*i/ribs;
        rings.push([t,.0245,0x1e262a],[t+.29/ribs,.0275,0x54585a]);
      }
      rings.push([.865,.025,0x20262a],[.885,.033,0x3c4448],[.90,.035,0x797773],
        [.931,.039,0x343839],[.972,.041,0x202423],[1,.036,0x272c2f]);
      const n=rings.length*around;
      const shape=geometry(new T.BufferGeometry());
      const p=new T.BufferAttribute(new Float32Array(3*n),3).setUsage(T.DynamicDrawUsage);
      const normals=new T.BufferAttribute(new Float32Array(3*n),3).setUsage(T.DynamicDrawUsage);
      const colors=new T.Uint8BufferAttribute(new Uint8Array(3*n),3,true);
      const faces=[],sx=[],sy=[],tint=new T.Color();
      for(let j=0;j<around;j++){
        sx.push(Math.cos(j*2*Math.PI/around));sy.push(Math.sin(j*2*Math.PI/around));
      }
      for(let i=0;i<rings.length;i++){
        tint.setHex(rings[i][2]);
        for(let j=0;j<around;j++){
          const a=i*around+j,b=i*around+(j+1)%around;
          colors.setXYZ(a,tint.r,tint.g,tint.b);
          if(i)faces.push(a-around,b-around,a,b-around,b,a);
        }
      }
      shape.setIndex(faces);
      shape.setAttribute('position',p);shape.setAttribute('normal',normals);shape.setAttribute('color',colors);
      shape.boundingSphere=new T.Sphere(new T.Vector3(0,.755,.16),.32);
      const finish=material(new T.MeshStandardMaterial({vertexColors:true,roughness:.66,metalness:.13}));
      const line=mesh(torso,shape,finish);line.name='helmet-supply';
      const A=supplyStart,B=A.clone().add(new T.Vector3(0,.118,.014));
      const C=new T.Vector3(),D=new T.Vector3(),axis=new T.Vector3();
      const dx=new T.Vector3(),dy=new T.Vector3(),q=new T.Vector3();
      const prev=new T.Quaternion(0,0,0,0);
      const v1=B.clone().sub(A),v2=new T.Vector3(),v3=new T.Vector3();
      function fit(){
        // A small deadband avoids buffer uploads when breathing at rest.
        if(Math.abs(prev.dot(helmet.quaternion))>.99999992)return;
        prev.copy(helmet.quaternion);
        D.copy(supplyEnd).applyQuaternion(prev).add(helmet.position);
        C.set(0,-.027,.097).applyQuaternion(prev).add(D);
        v2.subVectors(C,B);v3.subVectors(D,C);
        for(let i=0;i<rings.length;i++){
          const t=rings[i][0],r=rings[i][1],s=1-t;
          q.copy(A).multiplyScalar(s*s*s).addScaledVector(B,3*t*s*s)
            .addScaledVector(C,3*s*t*t).addScaledVector(D,t*t*t);
          axis.copy(v1).multiplyScalar(s*s).addScaledVector(v2,2*s*t).addScaledVector(v3,t*t).normalize();
          dx.set(1,0,0).addScaledVector(axis,-axis.x).normalize();
          dy.crossVectors(axis,dx);
          for(let j=0;j<around;j++){
            const x=dx.x*sx[j]+dy.x*sy[j],y=dx.y*sx[j]+dy.y*sy[j],z=dx.z*sx[j]+dy.z*sy[j];
            const k=i*around+j;
            p.setXYZ(k,q.x+x*r,q.y+y*r,q.z+z*r);
            normals.setXYZ(k,x,y,z);
          }
        }
        p.needsUpdate=normals.needsUpdate=true;
      }
      fit();
      return fit;
    })();
    const helmetShape=new T.BufferGeometry();
    const helmetSegments=mobile?22:28;
    const helmetStride=helmetSegments+1;
    const helmetPositions=[],helmetUvs=[],helmetFaces=[];
    for(let row=0;row<helmetRows.length;row++){
      const [y]=helmetRows[row];
      for(let segment=0;segment<=helmetSegments;segment++){
        const u=segment/helmetSegments,angle=u*Math.PI*2;
        const point=helmetSurfacePoint(y,angle,0);
        helmetPositions.push(point[0],point[1],point[2]);
        helmetUvs.push(.25+u,row/(helmetRows.length-1));
      }
    }
    for(let row=0;row<helmetRows.length-1;row++)for(let segment=0;segment<helmetSegments;segment++){
      const a=row*helmetStride+segment,b=a+1,c=a+helmetStride,d=c+1;
      helmetFaces.push(a,b,c,b,d,c);
    }
    const helmetBottom=helmetPositions.length/3;
    helmetPositions.push(0,-1,0);helmetUvs.push(.5,0);
    const helmetTop=helmetPositions.length/3;
    helmetPositions.push(0,1,0);helmetUvs.push(.5,1);
    for(let segment=0;segment<helmetSegments;segment++){
      helmetFaces.push(helmetBottom,segment+1,segment);
      const topRing=(helmetRows.length-1)*helmetStride;
      helmetFaces.push(helmetTop,topRing+segment,topRing+segment+1);
    }
    // Raised cheek, brow and chin plates use shallow nested surfaces.
    // Their chamfered faces share the existing shell draw call and material.
    const helmetColours=new Array(helmetPositions.length).fill(1);
    const panelYs=[-.670,-.480,-.200,.100,.380,.590,.730];
    const outerWidths=[.055,.285,.455,.485,.390,.220,.055];
    const innerWidths=[.022,.225,.385,.415,.315,.145,.022];
    function appendMoldedPanel(centre,widths,ys,lift,hex,steps=8){
      const first=helmetPositions.length/3;
      const tint=new T.Color(hex),stride=steps+1;
      for(let row=0;row<ys.length;row++){
        const y=ys[row];
        for(let column=0;column<=steps;column++){
          const across=column/steps*2-1;
          const angle=centre+across*widths[row];
          const point=helmetSurfacePoint(y,angle,lift);
          helmetPositions.push(point[0],point[1],point[2]);
          helmetUvs.push(.25+angle/(Math.PI*2),helmetTextureV(y));
          helmetColours.push(tint.r,tint.g,tint.b);
          if(row&&column){
            const a=first+(row-1)*stride+column-1,b=a+1,c=a+stride,d=c+1;
            helmetFaces.push(a,b,c,b,d,c);
          }
        }
      }
    }
    const cheekOuter=0xc9c2b5,cheekFace=0xf0e9dc;
    for(const side of [-1,1]){
      const centre=side>0?Math.PI/2:Math.PI*1.5;
      appendMoldedPanel(centre,outerWidths,panelYs,.012,cheekOuter);
      appendMoldedPanel(centre,innerWidths,panelYs,.026,cheekFace);
    }
    const browYs=[.635,.700,.780,.860,.930,.975];
    const browOuter=[.52,.65,.70,.63,.45,.19];
    const browInner=[.46,.59,.64,.57,.39,.13];
    appendMoldedPanel(Math.PI,browOuter,browYs,.004,cheekOuter,6);
    appendMoldedPanel(Math.PI,browInner,browYs,.011,cheekFace,6);
    // The jaw edge is formed by the graphite band in the joined mount mesh.
    helmetShape.setIndex(helmetFaces);
    helmetShape.setAttribute('position',new T.Float32BufferAttribute(helmetPositions,3));
    helmetShape.setAttribute('uv',new T.Float32BufferAttribute(helmetUvs,2));
    helmetShape.setAttribute('color',new T.Float32BufferAttribute(helmetColours,3));
    helmetShape.computeVertexNormals();
    // Join the two lighting directions at the atlas wrap. Keep the UV seam.
    const shellNormals=helmetShape.attributes.normal;
    const seam=new T.Vector3(),other=new T.Vector3();
    for(let i=0;i<helmetRows.length;i++){
      const a=i*helmetStride,b=a+helmetSegments;
      seam.fromBufferAttribute(shellNormals,a).add(other.fromBufferAttribute(shellNormals,b)).normalize();
      shellNormals.setXYZ(a,seam.x,seam.y,seam.z);
      shellNormals.setXYZ(b,seam.x,seam.y,seam.z);
    }
    compactSuitNormals(helmetShape);
    equipmentUV(helmetShape,1,126);
    const helmetCoat=material(new T.MeshStandardMaterial({map:shellMap,roughness:.48,metalness:.015}));
    if(!mobile)addSiteHelmetReflection(helmetCoat);
    const enamel=material(helmetCoat.clone());
    enamel.vertexColors=true;
    enamel.roughness=.44;
    if(!mobile)addSiteHelmetReflection(enamel);
    mesh(helmet,helmetShape,enamel,0,1.09,-.02).scale.set(.36,.285,.30);
    // The curved visor follows the shell front with a small stand-off for
    // its gold coating and continuous dark pressure seal.
    function lensDepth(x,y){
      const chin=smoothRamp((-y-.35)/.5);
      const radius=helmetRadiusAt(y)*(1+.14*chin);
      const centre=Math.max(0,1-x*x-y*y);
      return -Math.sqrt(Math.max(.0001,radius*radius-x*x))-.053-.052*centre;
    }
    const visorProfileAnchors=[[-.694,.151],[-.603,.251],[-.37,.397],[-.10,.588],
      [.149,.739],[.384,.72],[.517,.55],[.596,.263]];
    const visorCurve=new T.CatmullRomCurve3(
      visorProfileAnchors.map(function(point){return new T.Vector3(point[1],point[0],0);}),
      false,'centripetal'
    );
    const visorRows=visorCurve.getPoints(mobile?14:18);
    const visorColumns=mobile?14:18,visorPositions=[],visorUvs=[],visorFaces=[],visorNormals=[];
    const lensNormal=new T.Vector3();
    for(let row=0;row<visorRows.length;row++){
      const y=visorRows[row].y;
      const radius=helmetRadiusAt(y);
      const halfWidth=Math.min(visorRows[row].x,radius*.91);
      for(let column=0;column<=visorColumns;column++){
        const across=column/visorColumns*2-1;
        const x=halfWidth*across;
        const z=lensDepth(x,y);
        const dx=(lensDepth(x+.001,y)-lensDepth(x-.001,y))/.002;
        const dy=(lensDepth(x,y+.001)-lensDepth(x,y-.001))/.002;
        lensNormal.set(dx,dy,-1).normalize();
        visorNormals.push(lensNormal.x,lensNormal.y,lensNormal.z);
        visorPositions.push(x,y,z);
        visorUvs.push(column/visorColumns,row/(visorRows.length-1));
      }
    }
    const visorStride=visorColumns+1;
    for(let row=0;row<visorRows.length-1;row++)for(let column=0;column<visorColumns;column++){
      const a=row*visorStride+column,b=a+1,c=a+visorStride,d=c+1;
      visorFaces.push(a,c,b,b,c,d);
    }
    const visorGeometry=geometry(new T.BufferGeometry());
    visorGeometry.setIndex(visorFaces);
    visorGeometry.setAttribute('position',new T.Float32BufferAttribute(visorPositions,3));
    visorGeometry.setAttribute('uv',new T.Float32BufferAttribute(visorUvs,2));
    visorGeometry.setAttribute('normal',new T.Float32BufferAttribute(visorNormals,3));
    compactSuitNormals(visorGeometry);
    const visor=mesh(helmet,visorGeometry,visorCoat,0,1.09,-.02);
    visor.scale.set(.36,.285,.30);
    // Both temple locks, the continuous seal and cheek lights share one draw.
    // Profiles use axial distance and radius in helmet space. The outer
    // limits match the original collar, cam and lamp clearances.
    const driveMetal=material(new T.MeshStandardMaterial({vertexColors:true,roughness:.47,metalness:.36,side:T.DoubleSide,emissive:0x161918,emissiveIntensity:.24}));
    {
      const points=[],tints=[],faces=[],tint=new T.Color();
      const rubber=0x222a2d,graphite=0x454e50,edge=0x9da39f,bronze=0xb97845;
      const lock=[
        [.198,.030,rubber],[.208,.042,graphite],[.220,.051,edge],
        [.230,.055,bronze],[.239,.055,graphite],[.246,.051,edge],
        [.254,.048,bronze],[.260,.046,graphite],[.271,.049,edge],
        [.279,.051,graphite],[.282,.051,rubber]
      ];
      function fitting(side,n){
        const first=points.length/3;
        // The stepped profile makes a deep, chamfered metal hinge.
        const rows=mobile?[0,2,4,6,8,10]:[0,1,2,3,4,5,6,7,8,9,10];
        const yScale=1.62,zScale=1.80,faceDepth=.282+.095;
        for(let i=0;i<rows.length;i++){
          const k=rows[i];
          const [depth,r,colour]=lock[k];
          for(let j=0;j<n;j++){
            const a=j*2*Math.PI/n;
            const yOffset=yScale*r*Math.cos(a),zOffset=zScale*r*Math.sin(a);
            points.push(side*(depth+.095),1.09-side*yOffset,-.136+zOffset);
            tint.setHex(colour);tints.push(tint.r,tint.g,tint.b);
            if(i){
              const v=first+i*n+j,w=first+i*n+(j+1)%n;
              if(r>0)faces.push(v-n,v,w);
              faces.push(w,w-n,v-n);
            }
          }
        }
        function faceDisk(y,z,radius,colour,offset,sides=8){
          const start=points.length/3,x=side*(faceDepth+offset);
          tint.setHex(colour);tints.push(tint.r,tint.g,tint.b);
          points.push(x,y,z);
          for(let j=0;j<=sides;j++){
            const a=j*2*Math.PI/sides;
            points.push(x,y-side*radius*yScale*Math.cos(a),z+radius*zScale*Math.sin(a));
            tints.push(tint.r,tint.g,tint.b);
          }
          for(let j=0;j<sides;j++)faces.push(start,start+j+1,start+j+2);
        }
        function faceRing(y,z,outer,inner,colour,offset,sides=8){
          const start=points.length/3,x=side*(faceDepth+offset);
          tint.setHex(colour);
          for(let j=0;j<=sides;j++){
            const a=j*2*Math.PI/sides,ca=Math.cos(a),sa=Math.sin(a);
            points.push(x,y-side*outer*yScale*ca,z+outer*zScale*sa);
            tints.push(tint.r,tint.g,tint.b);
            points.push(x,y-side*inner*yScale*ca,z+inner*zScale*sa);
            tints.push(tint.r,tint.g,tint.b);
          }
          for(let j=0;j<sides;j++){
            const a=start+j*2,b=a+1,c=a+2,d=a+3;
            faces.push(a,c,b,c,d,b);
          }
        }
        function faceSlot(y,z,angle,length,width,offset){
          const start=points.length/3,x=side*(faceDepth+offset);
          const alongY=Math.cos(angle)*length*.5,alongZ=Math.sin(angle)*length*.5;
          const acrossY=-Math.sin(angle)*width*.5,acrossZ=Math.cos(angle)*width*.5;
          for(const [along,across] of [[-1,-1],[1,-1],[1,1],[-1,1]]){
            const dy=along*alongY+across*acrossY,dz=along*alongZ+across*acrossZ;
            points.push(x,y-side*dy*yScale,z+dz*zScale);
            tint.setHex(0x171d20);tints.push(tint.r,tint.g,tint.b);
          }
          faces.push(start,start+1,start+2,start,start+2,start+3);
        }
        // Octagonal face steps catch a clean highlight around the hinge.
        faceDisk(1.09,-.136,.051,0x252d30,0);
        faceRing(1.09,-.136,.050,.045,0xa4aaa4,.002);
        faceDisk(1.09,-.136,.045,0x434b4d,.004);
        faceRing(1.09,-.136,.044,.030,bronze,.005);
        faceDisk(1.09,-.136,.029,0x343c3f,.006);
        faceRing(1.09,-.136,.028,.019,edge,.008);
        faceDisk(1.09,-.136,.018,0x252d30,.010);
        // Small socket rings and slotted heads sit close to the face.
        for(const angle of [0,Math.PI/2,Math.PI,Math.PI*1.5]){
          const radius=.037;
          const y=1.09-side*radius*yScale*Math.cos(angle);
          const z=-.136+radius*zScale*Math.sin(angle);
          faceRing(y,z,.007,.0042,0x192125,.006,8);
          faceDisk(y,z,.0036,0x887456,.005,8);
          faceSlot(y,z,angle+.42,.0055,.00125,.006);
        }
      }
      for(const side of [-1,1]){
        fitting(side,mobile?8:10);
      }
      // Walk the perimeter of the actual lens once, including the four
      // corners. Start on the glass edge. The outer flange
      // returns into the shell so the gasket has no exposed back edge.
      const boundary=[],lastRow=visorRows.length-1;
      for(let x=0;x<visorColumns;x++)boundary.push(x);
      for(let y=0;y<lastRow;y++)boundary.push(y*visorStride+visorColumns);
      for(let x=visorColumns;x>0;x--)boundary.push(lastRow*visorStride+x);
      for(let y=lastRow;y>0;y--)boundary.push(y*visorStride);
      const sealStart=points.length/3;
      const seal=[
        [1,0,0x11191c],[.992,-.009,0x263136],
        [1.026,-.012,0x272728],[1.055,-.009,0x8d6845],
        [1.082,-.004,0xe5dfd2],[1.109,.022,0x30383a],
        [1.114,.055,0x182125]
      ];
      for(const index of boundary){
        const u=visorPositions[3*index],v=visorPositions[3*index+1];
        const shade=smoothRamp((v-.36)/.26);
        for(const [scale,depth,colour] of seal){
          const x=u*scale,y=v*scale;
          const overhang=scale===1?0:shade*(scale>1.01&&scale<1.07?.010:.002);
          points.push(x*.36,1.09+y*.285,-.02+.30*lensDepth(x,y)+depth-overhang);
          tint.setHex(colour);
          tints.push(tint.r,tint.g,tint.b);
        }
      }
      for(let i=0;i<boundary.length;i++){
        const a=sealStart+i*seal.length,b=sealStart+((i+1)%boundary.length)*seal.length;
        for(let k=0;k<seal.length-1;k++){
          faces.push(a+k,b+k,a+k+1,b+k,b+k+1,a+k+1);
        }
      }
      // A chamfered graphite band runs from each visor corner under the jaw.
      const jawSteps=16,jawRows=3,jawStart=points.length/3;
      const jawColours=[0x58605e,0x2a3336,0x171f22];
      for(let i=0;i<=jawSteps;i++){
        const t=2*i/jawSteps-1,absT=Math.abs(t);
        const angle=Math.PI+t*.58;
        const upperY=-.705+.20*absT;
        const lowerDepth=.082-.022*absT;
        const ys=[upperY,upperY-.014,upperY-lowerDepth];
        for(let row=0;row<jawRows;row++){
          const point=helmetSurfacePoint(ys[row],angle,.030);
          points.push(point[0]*.36,1.09+point[1]*.285,-.02+point[2]*.30-.002);
          tint.setHex(jawColours[row]);tints.push(tint.r,tint.g,tint.b);
          if(i){
            const a=jawStart+(i-1)*jawRows+row,b=jawStart+i*jawRows+row;
            if(row<jawRows-1)faces.push(a,b,a+1,b,b+1,a+1);
          }
        }
      }
      // Place the lamp bezels against the local shell curvature.
      function cheekLight(side){
        const centreAngle=Math.PI-side*.712,centreY=-.437,rotation=-side*.87;
        const sides=12,halfAngle=.211,halfY=.063;
        function lightPoint(scale,j,lift,colour){
          const q=j*2*Math.PI/sides,round=v=>Math.sign(v)*Math.sqrt(Math.abs(v));
          const c=round(Math.cos(q))*halfAngle*scale,d=round(Math.sin(q))*halfY*scale;
          const da=c*Math.cos(rotation)-d*Math.sin(rotation);
          const dy=c*Math.sin(rotation)+d*Math.cos(rotation);
          const p=helmetSurfacePoint(centreY+dy,centreAngle+da,lift);
          points.push(p[0]*.36,1.09+p[1]*.285,-.02+p[2]*.30);
          tint.setHex(colour);tints.push(tint.r,tint.g,tint.b);
        }
        const rimStart=points.length/3;
        for(let j=0;j<sides;j++){
          lightPoint(1,j,.019,0x202426);
          lightPoint(.72,j,.015,0x78807c);
        }
        for(let j=0;j<sides;j++){
          const a=rimStart+j*2,b=rimStart+((j+1)%sides)*2;
          faces.push(a,b,a+1,b,b+1,a+1);
        }
        const coreStart=points.length/3;
        const centre=helmetSurfacePoint(centreY,centreAngle,.018);
        points.push(centre[0]*.36,1.09+centre[1]*.285,-.02+centre[2]*.30);
        tint.setHex(0xe8f6ff);tints.push(tint.r,tint.g,tint.b);
        for(let j=0;j<sides;j++){
          const q=j*2*Math.PI/sides,round=v=>Math.sign(v)*Math.sqrt(Math.abs(v));
          const c=round(Math.cos(q))*halfAngle*.56,d=round(Math.sin(q))*halfY*.53;
          const da=c*Math.cos(rotation)-d*Math.sin(rotation);
          const dy=c*Math.sin(rotation)+d*Math.cos(rotation);
          const p=helmetSurfacePoint(centreY+dy,centreAngle+da,.0155);
          points.push(p[0]*.36,1.09+p[1]*.285,-.02+p[2]*.30);
          tint.setHex(0x96c3cd);tints.push(tint.r,tint.g,tint.b);
        }
        for(let j=0;j<sides;j++)faces.push(coreStart,coreStart+j+1,coreStart+(j+1)%sides+1);
      }
      // A frosted lamp on each cheek follows the shell surface.
      for(const side of [-1,1])cheekLight(side);
      // Keep the vent lips shallow and follow the actual polygonal shell
      // under the rear print. Share the fitting batch and existing material.
      if(!mobile)for(let row=0;row<5;row++){
        const first=points.length/3;
        for(let i=-2;i<=2;i++){
          const angle=i*.157;
          const step=2*Math.PI/helmetSegments;
          const chord=Math.cos(step/2)/Math.cos(angle-step*Math.round(angle/step));
          for(const [offset,relief,colour] of [[0,.001,0x474e4c],[1.2,.005,0xa7a79b],[2.25,.002,0x363d3e]]){
            const v=(126-(54+4*row+offset))/125*(helmetRows.length-1);
            const k=Math.floor(v),y=lerp(helmetRows[k][0],helmetRows[k+1][0],v-k);
            const r=helmetRadiusAt(y)*chord;
            points.push(.36*r*Math.sin(angle),1.09+.285*y,-.02+.30*r*Math.cos(angle)+relief);
            tint.setHex(colour);tints.push(tint.r,tint.g,tint.b);
          }
          if(i>-2){
            const a=first+3*(i+1);
            faces.push(a,a+1,a+3,a+3,a+1,a+4,a+1,a+2,a+4,a+4,a+2,a+5);
          }
        }
      }
      const mount=new T.BufferGeometry();
      mount.setAttribute('position',new T.Float32BufferAttribute(points,3));
      mount.setAttribute('color',new T.Float32BufferAttribute(tints,3));
      mount.setIndex(faces);
      mount.computeVertexNormals();
      compactSuitArrays(mount);
      mesh(helmet,mount,driveMetal);
    }
    // The samples seat in a rack fixed to the life-support case.
    const sampleCanGeo = geometry(new T.CylinderGeometry(0.032, 0.035, 0.125, 10));
    const sampleBandGeo = geometry(new T.TorusGeometry(0.032, 0.004, 5, 10));
    const sampleCapGeo = geometry(new T.CylinderGeometry(0.018, 0.018, 0.012, 8));
    const cargoSlots = [];
    for (let i = 0; i < 3; i++) {
      const x = (i - 1) * 0.08;
      const can = mesh(jacket, sampleCanGeo, palette.clay, x, 0.54, 0.397);
      const canBand = mesh(jacket, sampleBandGeo, portMat, x, 0.572, 0.397);
      canBand.rotation.x = Math.PI / 2;
      mesh(can, sampleCapGeo, packDark, 0, 0.066, 0);
      can.visible = i < clay;
      canBand.visible = i < clay;
      cargoSlots.push([can, canBand]);
    }
    // Bake the darkening of the compressed cloth into the sleeve vertices.
    // The weave and bump map remain shared with the body.
    const upperCloth = material(suitFabric.clone());
    // Keep the pressure limbs matte and let the shared weave catch a little light.
    upperCloth.roughness=.93;
    upperCloth.vertexColors=true;
    // The shared atlas carries both the weave and the stitched panels.
    // Keep that UV region and make its finish fully matte.
    upperCloth.map=upperCloth.bumpMap=shellMap;
    upperCloth.bumpScale=.038;
    // Place the binding on the articulated shin. Reuse its lowest eight
    // rings so the lock band cannot separate as the foot rolls. Each row
    // gives distance below the knee, outer radius and linear fabric colour.
    const gaiterRings=[
      [.209,.097,31,47,62],[.218,.094,27,41,54],
      [.227,.098,39,54,66],[.235,.095,27,38,52],
      [.243,.090,31,46,60],[.253,.094,42,56,69],
      [.261,.092,25,34,41],[.302,.086,19,26,29]
    ];
    // Bias-cut cloth. Distances run down the limb in local metres. The
    // compressed edge of a fold is narrow and the outward roll is broad.
    // Sculpt the rest pose once. The flex morph handles the moving crease.
    function drapeFold(h,span){
      const t=h/span;
      if(t<-3||t>4)return 0;
      return .81*Math.exp(-.84*(t-1.32)*(t-1.32))-Math.exp(-1.86*t*t);
    }
    function pressureSleeveGeometry(radius, length, jointEnd, phase, depthScale, thighForm, shinForm, kneeForm, forearm, articulatedJoint) {
      const height = length * (thighForm ? 0.97 : shinForm ? 0.98 : 0.92);
      const radialSegments = 20;
      const heightSegments = 18;
      depthScale = depthScale || 1;
      const topRadius = radius * (thighForm ? 1.0 : shinForm ? 1.04 : 0.93);
      const bottomRadius = radius * (thighForm ? 0.87 : shinForm ? 0.82 : forearm ? .77 : 1.0);
      const geo = geometry(new T.CylinderGeometry(topRadius, bottomRadius, height, radialSegments, heightSegments));
      const position = geo.attributes.position;
      const shade = new Uint8Array(position.count * 3);
      shade.fill(255);
      const halfHeight = height * 0.5;
      for (let i = 0; i < position.count; i++) {
        const x = position.getX(i), y = position.getY(i), z = position.getZ(i);
        if(shinForm && i < (heightSegments+1)*(radialSegments+1)){
          const row=Math.floor(i/(radialSegments+1));
          if(row>=10 && row<18){
            const [below,width,r,g,b]=gaiterRings[row-10];
            const f=width/Math.hypot(x,z);
            shade.set([r,g,b],i*3);
            const a=Math.atan2(z,x);
            const bend=.008*Math.sin(2*a+phase)+.009*Math.cos(a+phase);
            const slack=.044*Math.cos(a*3+phase+row*1.3);
            position.setXYZ(i,x*f*(1+slack),length*.5-below+bend,z*f*(.965+slack));
            continue;
          }
        }
        const shapedZ = z * depthScale;
        const radial = Math.hypot(x, shapedZ);
        if (radial < 1e-5) {
          if(articulatedJoint && y>0)position.setY(i,.035+radius*(kneeForm?.81:.835));
          continue;
        }
        const t = y / halfHeight;
        const angle = Math.atan2(shapedZ, x);
        const front = clamp(-shapedZ / radial, 0, 1);
        const pressure = 0.34 + front * 0.66;
        const skew = Math.sin(angle * 2 + phase) * 0.080
          + Math.sin(angle * 3 - phase * 0.7) * 0.031
          + Math.sin(angle + 2 * phase) * 0.050;
        const foldNear = jointEnd * (0.61 + skew + 0.018 * Math.sin(angle + phase * 0.8));
        const foldAtSeal = jointEnd * (0.82 + skew * 0.65 + 0.012 * Math.sin(angle * 2 - phase));
        const creaseNear = Math.exp(-Math.pow((t - foldNear) / 0.075, 2));
        const ridgeNear = Math.exp(-Math.pow((t - (foldNear - jointEnd * 0.10)) / 0.105, 2));
        const creaseSeal = Math.exp(-Math.pow((t - foldAtSeal) / 0.065, 2));
        const ridgeSeal = Math.exp(-Math.pow((t - (foldAtSeal - jointEnd * 0.085)) / 0.09, 2));
        const fineCenter = jointEnd * (.47 + skew * .42);
        const creaseFine = Math.exp(-Math.pow((t - fineCenter) / .052, 2));
        const ridgeFine = Math.exp(-Math.pow((t - (fineCenter - jointEnd * .075)) / .071, 2));
        const bend = Math.sin(3 * angle - phase + t * 5);
        // Shape the trouser leg with separate, soft muscle volumes.
        // The profiles fade before the hip and knee joins.
        const thighBulge = thighForm ? 0.028 * Math.exp(-Math.pow((t - 0.18) / 0.52, 2)) : 0;
        const thighQuad = thighForm ? 0.022 * Math.exp(-Math.pow((t - 0.12) / 0.43, 2)) * Math.pow(front, 1.35) : 0;
        const thighHamstring = thighForm ? 0.016 * Math.exp(-Math.pow((t - 0.08) / 0.40, 2)) * Math.pow(1 - front, 1.25) : 0;
        const thighSideMass = thighForm ? 0.013 * Math.exp(-Math.pow((t - 0.10) / 0.39, 2)) * Math.pow(Math.abs(Math.cos(angle)), 2) : 0;
        const kneeBlend = thighForm ? 0.012 * Math.exp(-Math.pow((t + 0.67) / 0.20, 2)) * (0.34 + 0.66 * front) : 0;
        const kneeTaper = thighForm ? 0.058 * Math.exp(-Math.pow((t + 0.81) / 0.19, 2)) : 0;
        const gather = Math.exp(-Math.pow((t - jointEnd * .29 - skew * 1.3) / .115, 2));
        const brokenFold = Math.sin(angle * 3 + phase + t * 4.7)
          * Math.exp(-Math.pow((t - jointEnd * .56) / .28, 2)) * (0.36 + 0.64 * front);
        // Pressure gathers crease unevenly around each moving joint.
        const fold = pressure * (.17 * ridgeNear - .22 * creaseNear + .11 * ridgeSeal
          - .18 * creaseSeal + .06 * ridgeFine - .085 * creaseFine);
        const panelCenter = jointEnd * (.74 + skew * .20);
        const panelDistance = Math.abs(t - panelCenter);
        const panelFacing = .3 + .7 * Math.pow(front, 1.5);
        const reinforcement = articulatedJoint ? 0
          : Math.exp(-Math.pow((t - panelCenter) / .19, 2)) * panelFacing;
        const panelSeam = articulatedJoint ? 0
          : Math.exp(-Math.pow((panelDistance - .19) / .032, 2)) * panelFacing;
        const ankleTaper = shinForm ? .014 * Math.exp(-Math.pow((t + .82) / .16, 2)) : 0;
        // The gaiter compresses unevenly just above the overshoe cuff. This
        // remains a static deformation of the existing shin vertices.
        const ankleCenter = -.72 + skew * .28;
        const ankleCrease = shinForm ? Math.exp(-Math.pow((t - ankleCenter) / .060, 2)) : 0;
        const ankleRidge = shinForm ? Math.exp(-Math.pow((t - (ankleCenter + .075)) / .085, 2)) : 0;
        const ankleHem = shinForm ? Math.exp(-Math.pow((t + .905 + skew * .10) / .026, 2)) : 0;
        const ankleHemRidge = shinForm ? Math.exp(-Math.pow((t + .858 + skew * .10) / .037, 2)) : 0;
        const sideSeam = shinForm ? Math.exp(-Math.pow(Math.sin(angle + phase * .08 + t * .10) / .052, 2)) : 0;
        // Give the lower leg a modest posterior calf swell that fades into the ankle.
        const calfContour = shinForm
          ? .028 * Math.exp(-Math.pow((t - .12) / .34, 2)) * (.68 + .32 * (1 - front)) : 0;
        // The printed knee shield sits on a shallow raised pad. Its edge
        // follows the atlas artwork and fades into the textile at both sides.
        const kneeAcross = kneeForm ? Math.pow(clamp((front - .02) / .80, 0, 1), .9) : 0;
        const kneeCurve = kneeForm ? .55 + .035 * Math.sin(angle + phase * .3) - .04 * Math.abs(x) / radial : 0;
        const kneeDistance = Math.abs(t - kneeCurve);
        const kneeHalf = .325 - .035 * Math.abs(x) / radial;
        const kneeFill = kneeForm
          ? smoothRamp((kneeHalf + .035 - kneeDistance) / .105) * kneeAcross : 0;
        const kneeEdge = kneeForm
          ? Math.exp(-Math.pow((kneeDistance - kneeHalf) / .038, 2)) * kneeAcross : 0;
        const kneeRelief = .022 * kneeFill + .006 * kneeEdge;
        const kneeFlexCenter = .39 + .04 * Math.sin(angle + phase * .7);
        const kneeFlex = kneeForm
          ? Math.exp(-Math.pow((t - kneeFlexCenter) / .085, 2)) * kneeAcross : 0;
        const kneeFlexRidge = kneeForm
          ? Math.exp(-Math.pow((t - (kneeFlexCenter + .075)) / .10, 2)) * kneeAcross : 0;

        // Elbows use a smaller padded face. Both joints have soft side
        // gussets and compression folds on the inside of each bend.
        const elbowAcross = articulatedJoint && !kneeForm
          ? Math.pow(clamp((shapedZ/radial - .08) / .78, 0, 1), 1.1) : 0;
        const elbowCenter = .42 + .035 * Math.sin(angle + phase * .55);
        const elbowDistance = Math.abs(t - elbowCenter);
        const elbowHalf = .31 - .035 * Math.abs(x) / radial;
        const elbowFill = elbowAcross
          ? smoothRamp((elbowHalf + .045 - elbowDistance) / .12) * elbowAcross : 0;
        const elbowEdge = elbowAcross
          ? Math.exp(-Math.pow((elbowDistance - elbowHalf) / .05, 2)) * elbowAcross : 0;
        const elbowFlex = elbowAcross
          ? Math.exp(-Math.pow((t - (elbowCenter - .11)) / .10, 2)) * elbowAcross : 0;
        const elbowFlexRidge = elbowAcross
          ? Math.exp(-Math.pow((t - (elbowCenter - .02)) / .12, 2)) * elbowAcross : 0;
        const jointGusset = articulatedJoint
          ? Math.exp(-Math.pow((Math.abs(x) / radial - .53) / .18, 2))
            * Math.exp(-Math.pow((t - .49 - .035 * Math.sin(angle * 2 + phase)) / .36, 2))
            * (.42 + .58 * front) : 0;
        const back = articulatedJoint
          ? Math.pow(clamp((.92 - (kneeForm ? front : Math.max(0,shapedZ/radial))) / .92, 0, 1), 1.1) : 0;
        const foldDrift = .035 * Math.sin(angle * 2 + phase) + .017 * Math.sin(angle * 3 - phase * .6);
        const backCrease = back * (
          Math.exp(-Math.pow((t - (.30 + foldDrift)) / .14, 2))
          + Math.exp(-Math.pow((t - (-.02 + foldDrift)) / .14, 2))
          + Math.exp(-Math.pow((t - (-.33 + foldDrift)) / .14, 2))
        );
        const backRidge = back * (
          Math.exp(-Math.pow((t - (.41 + foldDrift)) / .16, 2))
          + Math.exp(-Math.pow((t - (.09 + foldDrift)) / .16, 2))
          + Math.exp(-Math.pow((t - (-.22 + foldDrift)) / .16, 2))
        );
        const jointRelief = kneeRelief + .025 * elbowFill + .009 * elbowEdge + .019 * jointGusset;
        const jointBackRelief = articulatedJoint ? .012 * backRidge - .016 * backCrease : 0;
        const jointEndTaper = articulatedJoint
          ? .098*smoothRamp((t-.53)/.47)+.255*smoothRamp((-t-.04)/.96) : 0;
        const hipPressure = thighForm
          ? (0.38 + 0.62 * Math.pow(front, 1.35)) * (0.52 + 0.48 * Math.abs(Math.cos(angle))) : 0;
        const hipCenter = .77 + .055 * Math.sin(angle * 2 + phase) + .024 * Math.sin(angle * 3 - phase);
        const hipCrease = thighForm ? Math.exp(-Math.pow((t - hipCenter) / .082, 2)) * hipPressure : 0;
        const hipRidge = thighForm ? Math.exp(-Math.pow((t - (hipCenter + .105)) / .11, 2)) * hipPressure : 0;
        // Sew the retaining bands into the garment so the webbing follows
        // the folds instead of clipping through the knee when it flexes.
        const webbing = thighForm ? Math.exp(-Math.pow((t + .12 - .045*front)/.082, 4)) :
          shinForm ? Math.exp(-Math.pow((t + .59 - .052*front)/.095, 4)) : 0;
        const gaiter = shinForm ? clamp((-t-.5)/.32,0,1) : 0;
        const scale = 1 + thighBulge + thighQuad + thighHamstring + thighSideMass + kneeBlend - kneeTaper - ankleTaper
          + fold * (articulatedJoint ? .34 : kneeForm ? .3 : .7) + .016 * (1 - t * t) * bend
          - .034 * gather * (articulatedJoint ? .55 : 1) + .009 * reinforcement + .023 * brokenFold
          + .043 * ankleRidge - .072 * ankleCrease + .026 * ankleHemRidge - .018 * ankleHem
          - .004 * sideSeam * (1 - Math.abs(t) * .30) + calfContour + jointRelief + jointBackRelief
          + .016 * kneeFlexRidge - .026 * kneeFlex + .014 * elbowFlexRidge - .022 * elbowFlex - jointEndTaper
          + .020 * hipRidge - .034 * hipCrease + .032 * webbing + .064 * gaiter;
        // Tuck the upper liner underneath its flexible guard. The joint
        // and the liner turn together, so the overlap stays fixed in a step.
        // Taper both ends of the thigh into the moving waist and knee seals.
        const tuck=shinForm ? .21*smoothRamp((t-.47)/.34) :
          forearm ? .21*smoothRamp((t-.19)/.48) : thighForm ?
          .26*smoothRamp((t-.6)/.4)+.15*smoothRamp((-t-.61)/.39) : 0;
        const seal = Math.pow(Math.abs(t), 6);
        const occlusion = .15 * seal + pressure * (.26 * creaseNear + .22 * creaseSeal + .13 * creaseFine)
          + .30 * gather + .045 * reinforcement + .045 * panelSeam + .18 * ankleCrease + .045 * sideSeam
          + .035 * kneeEdge + .08 * kneeFlex + .07 * elbowEdge + .045 * elbowFlex
          + .10 * hipCrease + .075 * backCrease;
        const thighPanel = thighForm ? front * Math.exp(-Math.pow((Math.abs(t) - 0.16) / 0.74, 2)) : 0;
        const kneePanelJoin = thighForm ? front * Math.exp(-Math.pow((t + 0.27) / 0.045, 2)) : 0;
        const cuffSeam = shinForm ? Math.exp(-Math.pow((t + .61 + skew * .18) / .026, 2)) * (.34 + .66 * front) : 0;
        const hemSeam = shinForm ? Math.exp(-Math.pow((t + .905 + skew * .10) / .020, 2)) * (.44 + .56 * front) : 0;
        const seamDash = sideSeam * Math.pow(Math.max(0, Math.sin((t + 1) * Math.PI * 18 + phase)), 8);
        const lowerDust = shinForm ? clamp((-t - .42) / .58, 0, 1) * (.24 + .76 * front) : 0;
        const baseShade = Math.max(0, Math.min(255, 255 * (1 - occlusion)));
        const tonalPanel = .095 * reinforcement + .092 * panelSeam + .18 * thighPanel + .045 * kneePanelJoin
          + .025 * hipCrease + .018 * kneeFlex;
        const jointShade = .10 * kneeEdge + .045 * kneeFlex + .07 * elbowEdge + .025 * elbowFlex
          + .085 * backCrease - .035 * backRidge;
        const binding = (1 - .085 * webbing) * (1 - .26 * gaiter);
        const kneeTint = 0; // The shaped shield covers the navy stretch liner.
        const clothRed = lerp(29, 238, kneeTint);
        const clothGreen = lerp(46, 224, kneeTint);
        const clothBlue = lerp(60, 198, kneeTint);
        const redShade = Math.max(0, Math.min(255,
          baseShade * clothRed / 255 * (1 - tonalPanel - .10 * cuffSeam - .12 * hemSeam - .045 * seamDash - jointShade)));
        const greenShade = Math.max(0, Math.min(255,
          baseShade * clothGreen / 255 * (1 - tonalPanel * .98 - .11 * cuffSeam - .13 * hemSeam - .050 * seamDash - jointShade * .97)));
        const blueShade = Math.max(0, Math.min(255,
          baseShade * clothBlue / 255 * (1 - tonalPanel * .91 - .095 * cuffSeam - .12 * hemSeam - .045 * seamDash - jointShade * .88)));
        shade[i*3]=Math.round(redShade * (1 - .025 * lowerDust));
        shade[i*3+1]=Math.round(greenShade * (1 - .075 * lowerDust));
        shade[i*3+2]=Math.round(blueShade * (1 - .11 * lowerDust));
        if (binding<1) for(let channel=0;channel<3;channel++) shade[i*3+channel]*=binding;
        // Carry the volume of the thigh up to the waistband. Cut the calf
        // narrower at its ends and leave the broadest part behind the shin.
        const contour=thighForm?.94+.08*t+.045*Math.cos(2*t):
          shinForm?.878+.064*Math.cos(3*t-.7):forearm?.89+.053*t:kneeForm?.86:.845;
        // Bias cloth gathers away from the pressure seals at the ends.
        const settle=articulatedJoint?0:Math.max(0,1-t*t);
        const slack=.032*Math.cos(11*t+2.6*Math.sin(angle+phase))+.016*Math.sin(19*t+3*Math.cos(angle*2-phase));
        let fitted=scale*(1-tuck)*contour*(1+settle*slack);
        // Reinforce the outside of each sleeve. Keep the flexible inside
        // of the elbow free of the heavier cloth. All colour and relief
        // are baked into the existing sleeve vertices at construction.
        if(forearm || (articulatedJoint && !kneeForm)){
          const outward=Math.sign(phase)*x/radial;
          const span=forearm ? t+.34 : t-.13;
          const edge=.32-.28*front+.10*Math.sin(t*4);
          const arc=outward-edge;
          const face=smoothRamp((arc+.12)/.24);
          const lengthwise=1-smoothRamp((Math.abs(span)-.39)/.17);
          const wrap=face*lengthwise;
          const hem=Math.exp(-Math.pow(arc/.16,2))*lengthwise+
            face*Math.exp(-Math.pow((Math.abs(span)-.47)/.07,2));
          const pleat=t+(forearm?.56:.26)+.10*outward+.07*Math.sin(3*angle);
          const crease=Math.exp(-Math.pow(pleat/.068,2));
          const ridge=Math.exp(-Math.pow((pleat-.097)/.087,2));
          const flex=forearm?0:smoothRamp((.38-t)/.52)*smoothRamp((t+.87)/.46)*(1-.79*face);
          const shadow=clamp(1-.46*hem-.29*crease+.095*ridge-.55*flex-.25*elbowFill,.20,1);
          shade[i*3]*=shadow*(1-.37*wrap);
          shade[i*3+1]*=shadow*(1-.31*wrap);
          shade[i*3+2]*=shadow*(1-.265*wrap);
          fitted*=1+.027*wrap-.018*hem+.038*ridge-.038*crease;
        }
        let sleeveY=y;
        if(articulatedJoint && y>.035){
          // Round the cloth over the pivot. The old flat end cap was
          // exposed on the outside of a bend. Keep the printed panel
          // below the crown and use the six existing rings above it.
          const arc=(y-.035)/(halfHeight-.035)*1.42;
          const crown=radius*(kneeForm?.81:.835);
          const shoulder=crown/Math.hypot(x,z)*Math.cos(arc);
          const blend=smoothRamp(arc/.55);
          fitted=lerp(fitted,shoulder,blend);
          sleeveY=.035+crown*Math.sin(arc);
        }
        // The inseam pulls diagonally across the front of each leg.
        // Shorter folds collect behind the knee. Ease the inside edge of
        // the elbow so there is no dark ring when the arms hang at rest.
        const c=x/radial, s=shapedZ/radial;
        const side=phase>((thighForm||shinForm||kneeForm) ? .9 : 0) ? 1 : -1;
        const across=c*side, h=halfHeight-y;
        let crease=0;
        let legFoldShadow=0, legFoldRidge=0, pocketShade=0;
        if(thighForm){
          const inner=.5-.5*across;
          const taper=smoothRamp((.24-t)/.8);
          const rise=smoothRamp((t-.06)/.64);
          const thighInterior=smoothRamp((t+1)/.22)*smoothRamp((.99-t)/.20);
          const upperPull=drapeFold(h-.119+.057*across-.029*s,.018);
          const upperSettle=drapeFold(h-.16-.026*across-.011*s,.014);
          crease=rise*(.085*upperPull+.044*upperSettle)*(.44+.56*inner);
          crease+=taper*(.087*drapeFold(h-.288-.042*across+.015*s,.019)
            +.083*drapeFold(h-.34+.032*across-.029*s,.014)
            +.061*drapeFold(h-.36-.022*across-.009*s,.013));
          // A diagonal pull below the cargo pocket gives the cloth a soft break.
          const thighPull=drapeFold(h-.232-.064*across+.026*s,.026);
          crease+=.039*thighInterior*thighPull;
          legFoldShadow=thighInterior*(.25*Math.max(0,-upperPull)
            +.18*Math.max(0,-upperSettle)+.52*Math.max(0,-thighPull))*(.6+.4*front);
          legFoldRidge=thighInterior*(.18*Math.max(0,upperPull)
            +.13*Math.max(0,upperSettle)+.36*Math.max(0,thighPull));
          // Add a little front-thigh volume and taper the outer side above the knee.
          fitted*=1+.075*s*s+.038*inner+.04*rise
            +thighInterior*.022*front*Math.exp(-Math.pow((t-.04)/.38,2))
            -thighInterior*.014*Math.max(0,across)*Math.exp(-Math.pow((t+.72)/.22,2));
          // The existing pocket rests on a shallow, smoothly fading fabric support.
          const pocketYaw=side*.799;
          const pocketAngle=Math.atan2(-Math.cos(pocketYaw),Math.sin(pocketYaw));
          const pocketDelta=Math.atan2(Math.sin(angle-pocketAngle),Math.cos(angle-pocketAngle));
          // The bag is centred below the thigh midpoint. Fade its
          // contact shadow across the rounded welt and under the flap.
          const drop=y+.026-.008*side*Math.sin(pocketDelta)*2;
          const pocketSupport=Math.exp(-Math.pow(pocketDelta/.70,4))
            *Math.exp(-Math.pow(drop/.108,4))
            *smoothRamp((t+1)/.18)*smoothRamp((.98-t)/.17)*(.55+.45*front);
          fitted*=1+.014*pocketSupport;
          pocketShade=.57*Math.exp(-Math.pow(pocketDelta/.64,6)
            -Math.pow((drop+.008)/.111,6));
        }else if(shinForm){
          const shinInterior=smoothRamp((t+1)/.20)*smoothRamp((.98-t)/.20);
          const calfUpper=drapeFold(h-.151-.039*across-.022*s,.019);
          const calfMid=drapeFold(h-.19+.034*across+.012*s,.016);
          const calfLow=drapeFold(h-.255-.052*across+.024*s,.027);
          crease=.083*calfUpper+.086*calfMid+.038*shinInterior*calfLow;
          legFoldShadow=shinInterior*(.26*Math.max(0,-calfUpper)
            +.28*Math.max(0,-calfMid)+.42*Math.max(0,-calfLow))*(.55+.45*front);
          legFoldRidge=shinInterior*(.18*Math.max(0,calfUpper)
            +.20*Math.max(0,calfMid)+.30*Math.max(0,calfLow));
          const calfBack=.095*smoothRamp((s+.5)/1.4)*Math.exp(-Math.pow((h-.15)/.063,2));
          const ankleSettle=smoothRamp((h-.25)/.12);
          fitted*=1+calfBack+shinInterior*(.014*(1-front)*Math.exp(-Math.pow((h-.16)/.12,2))
            -.024*ankleSettle);
        }else if(articulatedJoint){
          const inside=kneeForm?(1+s)*.5:front;
          crease=(.45+.55*inside)*(.084*drapeFold(y+.03+.026*across+.009*s,.014)
            +.069*drapeFold(y+.068-.023*across-.012*s,.012));
        }else if(forearm){
          crease=.095*drapeFold(h-.152+.032*across-.031*s,.016)
            +.068*drapeFold(h-.179-.043*across+.017*s,.02)
            +.064*drapeFold(h-.248+.02*across-.022*s,.013);
          fitted*=1-.077*smoothRamp((h-.19)/.111)+.062*s*s;
        }
        if(thighForm||shinForm||forearm){
          crease*=1.25;
          if(thighForm)crease+=.061*drapeFold(h-.198-.053*across+.022*s,.018);
          if(shinForm)crease+=.059*drapeFold(h-.220+.031*across+.024*s,.021);
        }
        fitted*=1+crease;
        const relief=clamp(1+crease*4.7,.52,1.28);
        const legFoldTone=(thighForm||shinForm)
          ? clamp(1-.11*legFoldShadow+.035*legFoldRidge,.84,1.05) : 1;
        for(let j=i*3;j<i*3+3;j++)shade[j]=Math.min(255,Math.round(shade[j]*relief*legFoldTone*(1-pocketShade)));
        const crossX=1+.021*Math.cos(angle*2+phase)+.007*Math.sin(angle*3-phase);
        const crossZ=1-.016*Math.cos(angle*2+phase)+.008*Math.sin(angle*3-phase);
        position.setXYZ(i, x * fitted * crossX, sleeveY, shapedZ * fitted * crossZ);
      }
      geo.setAttribute('color', new T.BufferAttribute(shade, 3, true));
      geo.computeVertexNormals();
      // CylinderGeometry duplicates the first radial vertex at the UV seam.
      // Keep the two normals identical so the fold does not make a lighting line.
      const normal = geo.attributes.normal;
      const rowSize = radialSegments + 1;
      const seamNormal = new T.Vector3(), opposite = new T.Vector3();
      for (let row = 0; row <= heightSegments; row++) {
        const first = row * rowSize;
        const last = first + radialSegments;
        seamNormal.fromBufferAttribute(normal, first).add(opposite.fromBufferAttribute(normal, last)).normalize();
        normal.setXYZ(first, seamNormal.x, seamNormal.y, seamNormal.z);
        normal.setXYZ(last, seamNormal.x, seamNormal.y, seamNormal.z);
      }
      normal.needsUpdate = true;
      geo.computeBoundingBox();
      geo.computeBoundingSphere();
      return geo;
    }
    // Artist-adjustable Blender blocks. Bake once to 50 micron positions.
    // Ring topology is implicit. Only the pooled fabric material is used.
    const armPrint=[atob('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'),atob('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')];
    function clothSeam(norm,cols,rows) {
      const seam=new T.Vector3(),finish=new T.Vector3();
      for(let j=0;j<rows;j++){
        const a=j*(cols+1),b=a+cols;
        seam.fromBufferAttribute(norm,a).add(finish.fromBufferAttribute(norm,b)).normalize();
        norm.setXYZ(a,seam.x,seam.y,seam.z);
        norm.setXYZ(b,seam.x,seam.y,seam.z);
      }
    }
    function fittedSleeve(up,side){
      const src=armPrint[up?0:1],steps=24,rows=up?21:34;
      const stride=steps+1,faceEnd=stride*rows,count=faceEnd+1;
      const pos=new Float32Array(count*3),tint=new Uint8Array(count*3);
      const uv=new Float32Array(count*2),index=new Uint16Array(steps*(rows-1)*6+steps*3);
      const signed=k=>((src.charCodeAt(k)|(src.charCodeAt(k+1)<<8))<<16>>16)/20000;
      let next=0;
      function tri(a,b,c){
        index[next++]=a;
        index[next++]=side>0?b:c;
        index[next++]=side>0?c:b;
      }
      for(let i=0;i<count;i++){
        const cap=i>=faceEnd,row=cap?(up?0:rows-1):Math.floor(i/stride);
        const col=i%stride, j=7*(cap?steps*rows+i-faceEnd:row*steps+col%steps);
        const shade=src.charCodeAt(j+6)/170;
        pos[i*3]=signed(j)*side;pos[i*3+1]=signed(j+2);pos[i*3+2]=signed(j+4);
        tint[i*3]=Math.round(31*shade);tint[i*3+1]=Math.round(46*shade);tint[i*3+2]=Math.round(60*shade);
        uv[i*2]=cap?.5:col/steps;uv[i*2+1]=1-row/(rows-1);
        if(!cap&&row&&col){
          tri(i-stride-1,i-stride,i-1);tri(i-stride,i,i-1);
        }
      }
      for(let i=0;i<steps;i++){
        if(up)tri(faceEnd,i+1,i);
        const b=faceEnd-stride+i;
        if(!up)tri(faceEnd,b,b+1);
      }
      const g=geometry(new T.BufferGeometry());
      g.setIndex(new T.BufferAttribute(index,1));
      g.setAttribute('position',new T.BufferAttribute(pos,3));
      g.setAttribute('uv',new T.BufferAttribute(uv,2));
      g.setAttribute('color',new T.BufferAttribute(tint,3,true));
      g.computeVertexNormals();
      clothSeam(g.attributes.normal,steps,rows);
      if(!up)equipmentUV(g,333,381);
      return g;
    }

    function compactSuitArrays(g){
      // Store static unit normals and linear tints at 16-bit precision.
      // Keep joint and tread positions at full precision for foot planting.
      const data=g.attributes;
      compactSuitNormals(g);
      g.setAttribute('color',new T.BufferAttribute(Uint16Array.from(data.color.array,v=>Math.round(clamp(v,0,1)*65535)),3,true));
    }
    // The shoulder, pack and straps already have byte colours. Keep
    // those unchanged when compressing the static lighting directions.
    function compactSuitNormals(g){
      const data=g.attributes;
      g.setAttribute('normal',new T.BufferAttribute(Int16Array.from(data.normal.array,v=>Math.round(v*32767)),3,true));
    }
    // Both feet use this single mesh. The lowest tread vertices stay
    // 164 mm below the ankle, including after a slope change.
    function bootShell(){
      const points=[],tones=[],uvs=[],triangles=[];
      // The contact tests use the first 15 transverse sections below.
      const bootWidthScale=.674;
      // Keep the sole stations fixed. The upper part of each cross-section
      // carries the toe guard, heel counter and seam shadows.
      const stations=[
        [-.239,.052,.015,.003],[-.229,.101,.007,0],[-.204,.128,0,.003],[-.16,.136,0,0],
        [-.145,.1367,0,.001],[-.114,.138,0,.003],[-.068,.133,.003,0],[-.024,.124,.006,.003],
        [.012,.123,.006,0],[.05,.128,0,.003],[.077,.1232,0,.001],[.102,.119,0,0],
        [.123,.095,0,.003],[.129,.077,.002,.002],[.134,.051,.005,0]
      ];
      // Each ring follows the same centre-to-side sole outline. The upper
      // profile rolls over the instep and toe with a soft counter at the heel.
      let stride;
      for(let i=0;i<stations.length;i++){
        const [z,w,up,rib]=stations[i];
        const toe=clamp((-z-.10)/.13,0,1);
        const heel=clamp((z-.06)/.07,0,1);
        const half=[
          [0,-.164+up,.10],[w*.91,-.164+up,.14],[w+rib,-.15+up,.19],
          [w+rib,-.127+up,.24],[w*.965,-.124+up,.07],[w,-.118+up,.36],
          [w*.982,-.103+up+toe*.007,.42],[w*.968,-.092+toe*.014,.56],
          [w*.955,-.078+toe*.017,.68],[w*.930,-.050+toe*.004,.78],
          [w*.841,-.018-toe*.013,.86],[w*.702,.006-toe*.031+heel*.018,.91],
          [0,.042-toe*.060+heel*.013,.94]
        ];
        const outline=half.concat(half.slice(1,-1).reverse().map(([x,y,t])=>[-x,y,t]));
        // Duplicate the bottom-centre seam so the repeated fabric map stays
        // continuous. U follows the cross-section and V follows toe to heel.
        const ring=outline.concat([outline[0]]);
        stride=ring.length;
        const longitudinal=(z-stations[0][0])/(stations[stations.length-1][0]-stations[0][0]);
        for(let k=0;k<stride;k++){
          const profile=k===stride-1?0:k;
          const [x,y,t]=outline[profile];
          const side=Math.abs(x)/(w+rib+.001);
          // Keep the outsole contact corners below the same sole datum at all
          // stations. The upper and sidewall retain their existing profile.
          const soleContact=profile===0||profile===1||profile===stride-2;
          const baseY=soleContact?Math.min(-.155,y):y;
          const soleProfile=baseY-up;
          const upper=clamp((baseY+.112)/.155,0,1);
          const angle=Math.atan2(x,z-.008);
          const flex=Math.exp(-Math.pow((z+.009+.004*Math.sin(angle*2))/.024,2))*upper;
          const toeRail=Math.exp(-Math.pow((z+.145)/.006,2))*upper;
          const heelRail=Math.exp(-Math.pow((z-.077)/.006,2))*upper;
          const cuffBand=Math.exp(-Math.pow((z-.102)/.005,2))*upper*clamp((y+.05)/.10,0,1);
          const softDrape=Math.sin(z*53+angle*1.7+.4)*.0024*upper;
          const instepLift=.052*Math.exp(-Math.pow((z+.012)/.075,2))*upper*upper*(.72+.28*(1-side));
          const toeRoll=toe*upper*upper*.026;
          const railLift=.004*(toeRail+heelRail)+.003*cuffBand;
          const soleWear=clamp((-.055-y)/.13,0,1)*(.36+toe*.24+heel*.20);
          const sideDust=clamp((.012-y)/.145,0,1)*(.06+toe*.20+heel*.18)*(.22+.78*side);
          // A low rubber bumper wraps the toe and heel. Its boundary follows
          // the existing shell rings, so it adds no separate mesh or draw.
          const toeReach=clamp((-z-.045)/.145,0,1);
          const heelReach=clamp((z-.032)/.095,0,1);
          const lowerGuard=clamp((.012-baseY+.05*(toe+heel))/.06,0,1);
          const toeGuard=toeReach*lowerGuard*(.54+.46*side);
          const heelCounter=heelReach*lowerGuard*(.60+.40*side);
          const reinforcement=clamp(toeGuard+heelCounter,0,1);
          // A rounded rubber cap rises over the toe. Its curved edge and the
          // side gusset use the existing boot rings and vertex colours.
          const toeCapHeight=clamp((baseY+.135)/.10,0,1)*clamp((.018-baseY)/.045,0,1);
          const toeCapSpan=smoothRamp((-z-.118)/.045);
          const toeCap=toeCapSpan*toeCapHeight*(.88+.12*side);
          const toeCapEdgeZ=-.145+.014*side;
          const toeCapSeam=Math.exp(-Math.pow((z-toeCapEdgeZ)/.007,2))*toeCapHeight*(.30+.70*side);
          const toeScuff=toe*clamp((.025-baseY)/.16,0,1)*(.28+.72*side);
          const heelScuff=heel*clamp((.025-baseY)/.15,0,1)*(.22+.78*side);
          const scuffPattern=.48+.52*Math.max(0,Math.sin(i*4.7+profile*2.31+.8));
          const abrasion=clamp((toeScuff*.42+heelScuff*.27)*scuffPattern,0,.42);
          const sideSeam=Math.exp(-Math.pow((side-.952)/.033,2))*upper;
          const tongueSpan=clamp((.125-z)/.25,0,1)*clamp((z+.155)/.04,0,1);
          const tonguePanel=tongueSpan*Math.exp(-Math.pow(side/.62,4))*upper;
          const gussetSeam=Math.exp(-Math.pow((side-.75)/.085,2))*tongueSpan*upper;
          // Dark heel-counter cloth sits above the rubber heel wrap. Two
          // existing rings carry its stitched boundaries without new faces.
          const heelPanel=smoothRamp((z-.057)/.020)*(1-smoothRamp((z-.120)/.016))*upper*(.38+.62*side);
          const heelPanelSeam=(Math.exp(-Math.pow((z-.077)/.004,2))+Math.exp(-Math.pow((z-.123)/.004,2)))*upper*(.22+.78*side);
          const rail=clamp(toeRail+heelRail+cuffBand,0,1);
          const stitchPulse=Math.pow(Math.max(0,Math.sin(i*1.31+profile*1.77+.5)),10);
          const gussetStitch=gussetSeam*stitchPulse*.065;
          const stitch=sideSeam*stitchPulse*.073+rail*Math.pow(Math.max(0,Math.sin(profile*1.71+.3)),10)*.045+gussetStitch*1.12;
          const rubberDust=clamp(.28*toe+.24*heel+.18*sideDust+.18*soleWear+.12*abrasion,0,1);
          // The moulded rubber midsole follows the existing sidewall mesh.
          const midsoleBand=clamp((soleProfile+.158)/.028,0,1)*(1-clamp((soleProfile+.108)/.016,0,1));
          const midsoleLip=Math.exp(-Math.pow((soleProfile+.119)/.006,2));
          const midsoleGroove=Math.exp(-Math.pow((soleProfile+.145)/.005,2));
          const rubberMix=clamp(Math.max(reinforcement*1.4,midsoleBand*.94,(1-upper)*.42),0,1)*(.97-.12*rubberDust);
          const clothRed=.205*t*(1-soleWear*.10-sideDust*.045-rail*.065-.035*tonguePanel-.09*gussetSeam)+abrasion*.012+stitch*.16;
          const clothGreen=.212*t*(1-soleWear*.16-sideDust*.115-rail*.075-.039*tonguePanel-.10*gussetSeam)+abrasion*.014+stitch*.18;
          const clothBlue=.222*t*(1-soleWear*.24-sideDust*.175-rail*.055-.032*tonguePanel-.08*gussetSeam)+abrasion*.016+stitch*.19;
          // Dust lies on the raised lip. The recessed channel stays dark.
          const ledge=(1-.6*toe)*(.105*midsoleLip-.022*midsoleGroove)+.086*abrasion;
          const rubberRed=.043+.102*rubberDust+ledge;
          const rubberGreen=.047+.075*rubberDust+.84*ledge;
          const rubberBlue=.052+.056*rubberDust+.69*ledge;
          const rim=.12*toeRail+.06*abrasion+.55*ledge;
          const capRed=.036+.053*rubberDust+rim,capGreen=.035+.033*rubberDust+.82*rim,capBlue=.034+.028*rubberDust+.66*rim;
          const toeCapMix=clamp(.94*toeCap+.48*toeCapSeam,0,.98);
          const gussetLift=.0016*gussetSeam;
          const midsoleLift=soleContact?0:.0015*midsoleLip-.0007*midsoleGroove;
          const layer=Math.min(profile,stride-1-profile);
          const turnUp=upper*(1-side*.21);
          const soleRim=profile===3||profile===stride-4;
          const toeDrop=turnUp*smoothRamp((-z-.10)/.146)*.049;
          const upperTaper=1-.065*upper*(1-.22*toe);
          const width=x*bootWidthScale*(1-.025*flex*side-.055*upper*toe)*upperTaper;
          const edgeRelief=soleRim?.0025:0;
          // The fitted cap curves across the toes. Round the heel
          // counter and flatten the top of the tongue under the strap.
          const bend=toe*upper*side*side*.016;
          const crown=layer===12?.004-.019*heel:layer===11?.001-.013*heel:0;
          const heelDrop=layer>=7?smoothRamp((z-.041)/.093)*.014:0;
          points.push(width+Math.sign(width)*edgeRelief,
            baseY+softDrape-.0026*flex*side+railLift+instepLift-toeRoll+.003*toeCap+gussetLift+midsoleLift-toeDrop+crown-heelDrop,z+bend);
          const shellRed=clothRed*(1-rubberMix)+rubberRed*rubberMix;
          const shellGreen=clothGreen*(1-rubberMix)+rubberGreen*rubberMix;
          const shellBlue=clothBlue*(1-rubberMix)+rubberBlue*rubberMix;
          const dust=.144+.052*abrasion+.12*sideDust;
          if(layer<=2){
            // Alternate the existing outsole rings to read as transverse
            // lugs and shallow channels when a lifted foot exposes the tread.
            const lug=(i>0&&i<stations.length-1?(i%2===0?.026:-.003):-.012)*(layer===0?.68:layer===1?1:.72);
            tones.push(dust*.62+lug,dust*.55+lug*.80,dust*.49+lug*.66);
          }else if(layer===3)tones.push(.31,.202,.109);     // tight graphite welt
          else if(layer===4)tones.push(.027,.031,.033);     // moulded groove
          else if(layer===5)tones.push(.082,.085,.084);     // compressed midsole
          else if(layer===6)tones.push(.059,.067,.070);     // integrated outsole shoulder
          else{
            const cap=Math.max(toeCapMix,.92*smoothRamp((-z-.132)/.026));
            const cuff=1-smoothRamp((Math.hypot(x*bootWidthScale,z)-.067)/.063);
            const edge=(layer===7?.48:1)*(1-.77*cuff*upper);
            const baseRed=lerp(shellRed,capRed,cap),baseGreen=lerp(shellGreen,capGreen,cap),baseBlue=lerp(shellBlue,capBlue,cap);
            const panel=clamp(heelPanel*.92,0,.92),seam=clamp(heelPanelSeam*.80,0,.80);
            const panelRed=lerp(baseRed,.19,panel),panelGreen=lerp(baseGreen,.18,panel),panelBlue=lerp(baseBlue,.15,panel);
            tones.push(edge*lerp(panelRed,.30,seam),edge*lerp(panelGreen,.265,seam),edge*lerp(panelBlue,.22,seam));
          }
          uvs.push(k/(stride-1),longitudinal);
        }
        if(i)for(let k=0;k<stride-1;k++){
          const a=(i-1)*stride+k,b=a+1;
          triangles.push(a,b,a+stride,b,b+stride,a+stride);
        }
      }
      // Close each end across the width, in rows. Continue the colours
      // and bevels around the toe and heel without a central fan seam.
      for(const sign of [-1,1]){
        const base=sign<0?0:(stations.length-1)*stride;
        const last=stride-1,top=last/2;
        let below=base;
        for(let k=2;k<=top;k++){
          const r=base+k,l=base+last-k;
          const mid=k===top?r:points.length/3;
          if(k!==top){
            const index=3*r;
            const curve=.002+.007*smoothRamp((k-2)/6);
            points.push(0,points[index+1]+(k>8?.001:0),points[index+2]+sign*curve);
            tones.push(tones[index],tones[index+1],tones[index+2]);
            uvs.push(.5,.13+k*.016);
          }
          const r0=r-1,l0=l+1;
          if(sign<0)triangles.push(below,mid,r0,l0,mid,below);
          else triangles.push(below,r0,mid,l0,below,mid);
          if(k<top){
            if(sign<0)triangles.push(r0,mid,r,l0,l,mid);
            else triangles.push(r0,r,mid,l0,mid,l);
          }
          below=mid;
        }
      }
      // A pressure strap bridges the vamp and follows its actual section.
      const wrapStart=points.length/3;
      const strips=[
        [-.149,0,.024,.025,.021],[-.146,.006,.19,.16,.119],
        [-.143,.007,.053,.054,.061],[-.139,.007,.071,.072,.073],
        [-.136,.005,.144,.121,.087],[-.134,0,.03,.029,.027]
      ];
      const wrapWidth=15;
      for(let j=0;j<strips.length;j++){
        const [z,depth,r,g,b]=strips[j];
        const row=z<-.145?3:z<-.114?4:5;
        const t=(z-stations[row][0])/(stations[row+1][0]-stations[row][0]);
        for(let k=0;k<wrapWidth;k++){
          const v=((row*stride)+5+k)*3;
          const x=lerp(points[v],points[v+3*stride],t);
          const y=lerp(points[v+1],points[v+1+3*stride],t);
          const edge=Math.min(k,wrapWidth-1-k);
          const h=edge===0?-.002:depth;
          const turn=(k-7)*Math.PI/14;
          points.push(x-h*Math.sin(turn),y+h*Math.cos(turn),z);
          const occlusion=edge===0?.13:edge===1?.47:1;
          tones.push(r*occlusion,g*occlusion,b*occlusion);
          uvs.push(.5+(k-7)/21,.43+(z+.13)*2);
          if(j&&k){
            const n=wrapStart+j*wrapWidth+k;
            triangles.push(n-wrapWidth-1,n-wrapWidth,n-1,n-wrapWidth,n,n-1);
          }
        }
      }
      // Stitch the rubber tread blocks and the instep fastenings into the
      // existing boot index. The original sole indices still drive contact.
      function trimPart(x,y,z,w,h,d,tint,slope=0,roll=0){
        const base=points.length/3;
        const ca=Math.cos(slope),sa=Math.sin(slope),cb=Math.cos(roll),sb=Math.sin(roll);
        for(let q=0;q<8;q++){
          const a=(q&1?.5:-.5)*w,b=(q&2?.5:-.5)*h,c=(q&4?.5:-.5)*d;
          const v=ca*b-sa*c,shade=(q&2)?1:.52;
          points.push(x+a*cb-v*sb,y+v*cb+a*sb,z+b*sa+c*ca);
          tones.push(tint[0]*shade,tint[1]*shade,tint[2]*shade);
          uvs.push(.35+a,.45+c);
        }
        for(const i of [0,2,1,1,2,3,4,5,6,6,5,7,0,1,4,4,1,5,2,6,3,3,6,7,0,4,2,2,4,6,1,3,5,5,3,7])triangles.push(base+i);
      }
      const rubber=[.033,.032,.030],web=[.07,.073,.078],alloy=[.267,.223,.171];
      for(const side of [-1,1]){
        for(const row of [2,3,5,6,9,11,12]){
          const [z,w]=stations[row];
          const h=row===6?.015:.027;
          trimPart(side*(w*bootWidthScale+.0008),-.141,z,.013,h,row>=11?.011:.018,
            row===6?rubber:[.107,.077,.05],side*.10);
        }
      }
      // The tongue takes its profile from the instep. The cord bends over
      // the crown between pairs of recessed hooks. Everything shares one
      // index and one material with the shoe, down to the raised welt.
      function cord(a,b,r,tint){
        const axis=new T.Vector3().subVectors(b,a).normalize();
        const right=new T.Vector3(0,1,0);
        if(Math.abs(axis.y)>.97)right.set(1,0,0);
        right.cross(axis).normalize();
        const up=new T.Vector3().crossVectors(axis,right);
        const base=points.length/3;
        const n=mobile?5:7;
        for(let k=0;k<2;k++){
          const pt=k?b:a;
          for(let j=0;j<n;j++){
            const u=2*Math.PI*j/n,s=Math.sin(u)*r,c=Math.cos(u)*r;
            for(const d of ['x','y','z'])points.push(pt[d]+right[d]*c+up[d]*s);
            tones.push(...tint);
            uvs.push(.3+.08*k,.4+.05*Math.sin(u));
            if(k){
              const l=base+j,h=base+(j+1)%n;
              triangles.push(l,h,l+n,h,h+n,l+n);
            }
          }
        }
      }
      const laces=[],braid=[.15,.129,.099];
      for(const z of [-.129,-.106,-.084,-.064]){
        const row=z<-.114?4:z<-.068?5:6;
        const t=(z-stations[row][0])/(stations[row+1][0]-stations[row][0]);
        function crest(index){
          const i=(stride*row+index)*3+1;
          return lerp(points[i],points[i+3*stride],t);
        }
        const crown=crest(12),edge=crest(11);
        const outer=.046;
        const h=lerp(edge,crown,.245)+.008;
        const anchors=[-1,1].map(sign=>{
          const x=sign*outer;
          trimPart(x,h-.013,z,.023,.032,.018,web,-.36,-sign*.49);
          trimPart(x,h+.002,z,.017,.012,.013,alloy,-.36,-sign*.49);
          trimPart(x,h+.008,z,.011,.005,.008,rubber,-.36,-sign*.49);
          return new T.Vector3(x,h+.009,z);
        });
        const here={anchors,crown,z},last=laces[laces.length-1];
        if(last){
          for(const i of [0,1]){
            const mid=new T.Vector3(0,(crown+last.crown)*.5+.014+i*.009,(last.z+z)*.5);
            cord(last.anchors[i],mid,.0046,braid);
            cord(mid,anchors[1-i],.0046,braid);
            cord(last.anchors[i],anchors[i],.0041,web);
          }
        }
        laces.push(here);
      }
      // Thin toe box, flexible vamp and deep heel. Only change the shape
      // above the welt. The sole centre and the step solver keep their datum.
      for(let i=0;i<points.length;i+=3){
        const z=points[i+2],y=points[i+1];
        const reach=smoothRamp((-z-.038)/.147);
        const height=Math.max(y+.115,0);
        points[i]*=.804+.041*smoothRamp((-z-.031)/.148);
        points[i+1]-=.43*height*reach;
        points[i+2]=-.058+(z+.058)*.861;
      }
      // Flexible gaiter seated inside the shell, with two reinforced folds
      // and a low locking tab. Share the boot index and fabric material.
      const lipStart=points.length/3,around=mobile?20:28;
      const cuff=[
        [-.074,.068,.079,.059],[-.041,.070,.081,.082],
        [-.019,.075,.085,.111],[.015,.079,.087,.07],
        [.021,.080,.088,.135],[.026,.082,.09,.155],
        [.032,.078,.086,.028],[.051,.079,.084,.067],
        [.072,.080,.084,.098],[.079,.082,.085,.029],
        [.096,.083,.086,.039],[.101,.083,.087,.095],
        [.119,.083,.085,.063],[.125,.085,.088,.104],
        [.131,.086,.089,.144],[.134,.079,.081,.023],
        [.127,.063,.065,.012],[.117,.039,.041,.015]
      ];
      for(let j=0;j<cuff.length;j++){
        const [h,w,d,shade]=cuff[j];
        for(let k=0;k<=around;k++){
          const a=k*Math.PI*2/around,cs=Math.cos(a),sn=Math.sin(a);
          const welt=(j===4||j===5||j===9||j===10);
          const pressure=welt?0:.003*Math.cos(3*a+.75*j);
          const frontRise=(j>6?.009:.004)*cs;
          points.push((w+pressure)*sn,h+frontRise,-.003-(d+pressure)*cs);
          const t=shade*(1-.35*Math.exp(-Math.pow(sn/.2,2)));
          tones.push(t*1.04,t,t*.92);
          uvs.push(.07+.86*k/around,.36+.3*j/cuff.length);
          if(j&&k){
            const b=lipStart+j*(around+1)+k;
            triangles.push(b-around-2,b-1,b-around-1,b-1,b,b-around-1);
          }
        }
      }
      for(const sign of [-1,1]){
        // The counter stiffens both sides of the heel. The loop on the
        // rear is visible during the walk and stays fixed to the ankle.
        trimPart(sign*.054,-.041,.056,.024,.115,.031,web,-.25,-sign*.093);
        trimPart(sign*.060,-.022,.054,.017,.022,.024,alloy,-.25);
        trimPart(sign*.063,-.022,.054,.017,.014,.017,rubber,-.25);
        trimPart(sign*.076,.079,.015,.015,.049,.035,web,0,-sign*.09);
        trimPart(sign*.082,.084,.016,.008,.023,.027,alloy);
        trimPart(sign*.085,.085,.016,.006,.013,.018,rubber);
      }
      trimPart(0,.057,.075,.037,.115,.025,web,-.04);
      trimPart(0,.097,.088,.028,.057,.013,[.197,.122,.052],-.04);
      trimPart(0,.096,.096,.020,.042,.007,rubber,-.04);
      trimPart(0,.037,.083,.028,.016,.019,alloy);
      trimPart(0,.089,-.086,.062,.034,.027,rubber);
      trimPart(0,.089,-.099,.052,.027,.005,alloy);
      trimPart(0,.089,-.102,.034,.016,.004,rubber);
      const form=geometry(new T.BufferGeometry());
      form.setIndex(triangles);
      form.setAttribute('position',new T.Float32BufferAttribute(points,3));
      form.setAttribute('color',new T.Float32BufferAttribute(tones,3));
      form.setAttribute('uv',new T.Float32BufferAttribute(uvs,2));
      form.computeVertexNormals();
      // Keep the duplicated UV seam geometrically smooth at every station.
      const normal=form.attributes.normal;
      const seamNormal=new T.Vector3(),opposite=new T.Vector3();
      for(let row=0;row<stations.length;row++){
        const first=row*stride,last=first+stride-1;
        seamNormal.fromBufferAttribute(normal,first).add(opposite.fromBufferAttribute(normal,last)).normalize();
        normal.setXYZ(first,seamNormal.x,seamNormal.y,seamNormal.z);
        normal.setXYZ(last,seamNormal.x,seamNormal.y,seamNormal.z);
      }
      compactSuitArrays(form);
      form.userData={lipStart,around};
      return form;
    }
    const overboot=bootShell();
    const bootCloth=material(new T.MeshStandardMaterial({color:0xe3e4e5,vertexColors:true,map:suitFabricMap,bumpMap:suitFabricMap,bumpScale:.026,roughness:.995,metalness:0}));
    function pressureGloveGeometry(side) {
      // Bake the cuff, palm, thumb and four curled digits into one mesh per hand.
      // The hand group stays at the existing IK anchor and follows the same rig.
      const positions = [];
      const colors = [];
      const uvs = [];
      const indices = [];
      const cuffBase = new T.Color(0x252e31);
      const cuffPanel = new T.Color(0xeee7d8);
      const cuffStitch = new T.Color(0xb9aa8d);
      const cuffThread = new T.Color(0xe9d9b6);
      const rubber = new T.Color(0x11171b);
      const wornLeather = new T.Color(0x605644);
      const palmBase = new T.Color(0x30383b);
      const palmPanel = new T.Color(0xd1c7b7);
      const fingerBase = new T.Color(0x26313d);
      const fingerPanel = new T.Color(0xe6dac7);
      const knuckleThread = new T.Color(0xf7f0df);
      const jointShadow = new T.Color(0x171e22);

      function pushVertex(point, color, u, v) {
        const index = positions.length / 3;
        positions.push(point[0], point[1], point[2]);
        colors.push(color.r, color.g, color.b);
        // Both gloves share the pressure suit's woven panel and edge stitching.
        uvs.push(u ?? (.5 + 2.7 * point[0] + .65 * point[2]),
                 v ?? (.44 + 5.6 * point[1] - .35 * point[2]));
        return index;
      }

      function appendCuff() {
        // The upper end tucks under the sleeve. The tapered lower end meets
        // the glove palm, with two shallow ribs and narrow stitched witness lines.
        const rings = [
          [.105, .036, .035, .035], [.097, .047, .046, .035],
          [.089, .049, .048, .035], [.074, .049, .048, .035],
          [.071, .052, .051, .035], [.064, .052, .051, .035],
          [.061, .050, .049, .035], [.056, .051, .050, .035],
          [.050, .055, .052, .035], [.043, .054, .049, .031],
          [.037, .079, .066, .028], [.028, .064, .051, .027]
        ];
        const radial = 14;
        const first = positions.length / 3;
        for (let row = 0; row < rings.length; row++) {
          const y = rings[row][0];
          for (let segment = 0; segment < radial; segment++) {
            const angle = segment / radial * Math.PI * 2;
            const c = Math.cos(angle), s = Math.sin(angle);
            const cuffFit = row<10 ? 1 : row===10 ? .745 : .91;
            const point = [rings[row][1] * c * cuffFit, y, rings[row][3] + rings[row][2] * s * cuffFit];
            const front = Math.max(0, -s);
            const rim = row===4 || row===6 || row===9;
            const color = cuffBase.clone().lerp(cuffPanel, rim ? .49 : row<4 ? .015 + front * .02 : .12 + front * .05);
            if (row===4 || row===5) {
              color.set(segment===3 || segment===10 ? 0xe8d8b8 : 0xbb6032);
            } else if (row===6 || row===9) {
              // Dark silicone rings separate the textile cuff from the palm.
              color.lerp(rubber, .78 + front * .08);
            } else if (row===7 || row===10) {
              color.lerp(rubber, .47 + front * .12);
            } else if (row===8 && segment%2===0) {
              color.lerp(cuffStitch,.42);
            }
            if ((row===1 || row===2 || row===3 || row===8) && (segment===9 || segment===11)) {
              color.lerp(cuffThread, .34);
            }
            pushVertex(point, color);
          }
        }
        for (let row = 0; row < rings.length - 1; row++) {
          for (let segment = 0; segment < radial; segment++) {
            const next = (segment + 1) % radial;
            const a = first + row * radial + segment;
            const around = first + row * radial + next;
            const below = first + (row + 1) * radial + segment;
            const belowAround = first + (row + 1) * radial + next;
            indices.push(a, around, below, around, belowAround, below);
          }
        }
      }

      function appendEllipsoid(center, scale, getColor, around, vertical, shapePoint) {
        function pointOnSurface(nx, ny, nz) {
          const point = [center[0] + scale[0] * nx,
            center[1] + scale[1] * ny, center[2] + scale[2] * nz];
          return shapePoint ? shapePoint(point, nx, ny, nz) : point;
        }
        const ringStart = positions.length / 3;
        const bottom = pushVertex(pointOnSurface(0, -1, 0), getColor(0, -1, 0));
        const rows = [];
        for (let row = 1; row < vertical; row++) {
          const latitude = -Math.PI * 0.5 + Math.PI * row / vertical;
          const ring = positions.length / 3;
          rows.push(ring);
          const cy = Math.sin(latitude), r = Math.cos(latitude);
          for (let segment = 0; segment < around; segment++) {
            const longitude = segment / around * Math.PI * 2;
            const nx = r * Math.cos(longitude);
            const nz = r * Math.sin(longitude);
            pushVertex(pointOnSurface(nx, cy, nz), getColor(nx, cy, nz));
          }
        }
        const top = pushVertex(pointOnSurface(0, 1, 0), getColor(0, 1, 0));
        const firstRow = rows[0];
        for (let segment = 0; segment < around; segment++) {
          const next = (segment + 1) % around;
          indices.push(bottom, firstRow + segment, firstRow + next);
        }
        for (let row = 0; row < rows.length - 1; row++) {
          const lower = rows[row], upper = rows[row + 1];
          for (let segment = 0; segment < around; segment++) {
            const next = (segment + 1) % around;
            const a = lower + segment, b = upper + segment;
            const c = lower + next, d = upper + next;
            indices.push(a, b, c, b, d, c);
          }
        }
        const lastRow = rows[rows.length - 1];
        for (let segment = 0; segment < around; segment++) {
          const next = (segment + 1) % around;
          indices.push(lastRow + segment, top, lastRow + next);
        }
        return ringStart;
      }

      let relaxedPath=null;
      const relaxed=[];
      function appendTube(points, radius, getColor, longitudinal, radial, shapeRadius, shapePoint) {
        const curve = new T.CatmullRomCurve3(points.map(function (point) {
          return new T.Vector3(point[0], point[1], point[2]);
        }), false, 'centripetal');
        const frames = curve.computeFrenetFrames(longitudinal, false);
        const restCurve=relaxedPath && new T.CatmullRomCurve3(relaxedPath.map(p=>new T.Vector3(...p)));
        const restFrames=restCurve && restCurve.computeFrenetFrames(longitudinal,false);
        const first = positions.length / 3;
        for (let row = 0; row <= longitudinal; row++) {
          const t = row / longitudinal;
          const center = curve.getPointAt(t);
          const rest=restCurve && restCurve.getPointAt(t);
          const frameNormal = frames.normals[row];
          const frameBinormal = frames.binormals[row];
          const endTaper = Math.min(1, .78 + t*3, .40 + (1-t)*5.8);
          const rowRadius = radius * endTaper * (shapeRadius ? shapeRadius(t) : 1);
          for (let segment = 0; segment < radial; segment++) {
            const angle = segment / radial * Math.PI * 2;
            const cs = Math.cos(angle), sn = Math.sin(angle);
            const point = [
              center.x + rowRadius * (frameNormal.x * cs + frameBinormal.x * sn),
              center.y + rowRadius * (frameNormal.y * cs + frameBinormal.y * sn),
              center.z + rowRadius * (frameNormal.z * cs + frameBinormal.z * sn)
            ];
            if(shapePoint)shapePoint(point,center,t,angle);
            if(rest){
              const n=restFrames.normals[row], b=restFrames.binormals[row];
              const restPoint=[rest.x+rowRadius*(n.x*cs+b.x*sn),
                rest.y+rowRadius*(n.y*cs+b.y*sn),rest.z+rowRadius*(n.z*cs+b.z*sn)];
              if(shapePoint)shapePoint(restPoint,rest,t,angle);
              relaxed.push(...restPoint);
            }
            // Follow each finger around the bent joint. Place the vertical
            // stitch rows along the edges of each reinforced finger pad.
            const across = (point[0] - center.x) / radius;
            pushVertex(point, getColor(t, angle, point), .50 + .23 * across, 1-t);
          }
        }
        for (let row = 0; row < longitudinal; row++) {
          for (let segment = 0; segment < radial; segment++) {
            const next = (segment + 1) % radial;
            const a = first + row * radial + segment;
            const around = first + row * radial + next;
            const ahead = first + (row + 1) * radial + segment;
            const aheadAround = first + (row + 1) * radial + next;
            indices.push(a, around, ahead, around, aheadAround, ahead);
          }
        }
        if(restCurve)relaxed.push(...relaxedPath[0],...relaxedPath[relaxedPath.length-1]);
        const startCap = pushVertex(points[0], getColor(0, 0, points[0]), .5, 1);
        const endCap = pushVertex(points[points.length - 1], getColor(1, 0, points[points.length - 1]), .5, 0);
        const endRing = first + longitudinal * radial;
        for (let segment = 0; segment < radial; segment++) {
          const next = (segment + 1) % radial;
          indices.push(startCap, first + next, first + segment);
          indices.push(endCap, endRing + segment, endRing + next);
        }
      }

      appendCuff();

      // The tool runs along the local X axis. Leave a 48 mm channel
      // between the palm pad, opposing thumb and curled fingertips.
      appendEllipsoid([0, -.002, .0548], [.068, .055, .0304], function (nx, ny, nz) {
        const patch = Math.max(0, 1 - nx * nx - .8 * ny * ny);
        const dorsal = Math.max(0, Math.min(1, (nz + .12) / .88));
        const knuckles = Math.exp(-Math.pow((ny + .57) / .32, 2));
        const backPanel = Math.exp(-Math.pow(nx / .72, 4)) *
          Math.exp(-Math.pow((ny + .04) / .92, 4));
        const panelEdge = Math.exp(-Math.pow((Math.abs(nx) - .74) / .065, 2));
        const thumbSaddle = Math.exp(-Math.pow((nx * side - .73) / .19, 2)) *
          Math.exp(-Math.pow((ny - .20) / .34, 2));
        const color = palmBase.clone().lerp(palmPanel,
          .10 + .30 * dorsal * patch + .12 * knuckles * dorsal +
          .62 * backPanel * dorsal + .18 * thumbSaddle * dorsal);
        // A stitched leather overlay covers the back of the hand.
        const margin=smoothRamp((Math.abs(nx)-.58)/.13);
        const band=smoothRamp((ny+.76)/.18)*(1-smoothRamp((ny-.36)/.19));
        color.lerp(palmPanel,band*dorsal*(1-margin)*.78);
        // Four dorsal knuckle pads share a dark flex band. Scuff
        // the ridges where they carry the load on the handle.
        const pad=.5+.5*Math.cos((nx*side-.21)*14);
        const gusset=smoothRamp((ny+.51)/.055)*(1-smoothRamp((ny+.32)/.09));
        const returnEdge=smoothRamp((Math.abs(nx)-.48)/.20);
        color.lerp(jointShadow,dorsal*(.52*gusset+.38*knuckles*(1-pad)));
        color.lerp(wornLeather,.48*returnEdge*dorsal);
        color.lerp(cuffThread,pad*knuckles*dorsal*.55);
        color.lerp(cuffStitch, .16 * panelEdge * dorsal);
        color.lerp(wornLeather, .022 * Math.max(0, nx * nz));
        return color;
      }, 16, 12, function (point, nx, ny, nz) {
        // Flatten the palm across the metacarpals. Broaden the index
        // and thumb side and carry the heel into the pressure cuff.
        const u=Math.sign(nx)*Math.pow(Math.abs(nx),.76);
        const v=Math.sign(ny)*Math.pow(Math.abs(ny),.79);
        const ridge=Math.max(0,nz)*Math.max(0,1-ny*ny);
        point[0]=u*(.061-.007*v+.003*u*side);
        point[1]=-.001+.061*v+.005*nx*side*Math.max(0,-v);
        const pad=.5+.5*Math.cos((nx*side-.21)*14);
        const joint=Math.exp(-Math.pow((ny+.55)/.27,2));
        point[2]+=ridge*(.002+.004*Math.max(0,side*nx)+joint*(.008*pad-.003));
        point[0]*=1-.052*ridge;
        point[1]+=.004*ridge*(1-pad)*joint;
        return point;
      });
      // Turn the liner into the cuff. Use its existing radial rows to
      // close the underside and taper the seal into the palm leather.
      // Each station is [height, half width, front, back].
      const sealRows=[
        [.011,0,.052,.052], [.013,.036,.035,.066],
        [.018,.048,.026,.074], [.022,.055,.018,.078],
        [.025,.059,.010,.080], [.026,.061,-.001,.081],
        [.0265,.063,-.018,.078], [.028,.064,-.024,.078],
        [.032,.066,-.018,.085], [.036,.068,-.020,.086],
        [.038,0,.034,.034]
      ];
      appendEllipsoid([0,0,0],[1,1,1],function(nx,ny){
        return rubber.clone().lerp(palmBase,smoothRamp((.40-ny)/.85));
      },14,10,function(point,nx,ny,nz){
        const row=Math.round((Math.asin(ny)/Math.PI+.5)*10);
        const [height,width,front,back]=sealRows[row];
        const radius=Math.hypot(nx,nz)||1;
        point[0]=width*nx/radius;
        point[1]=height;
        point[2]=.5*(front+back)+.5*(back-front)*nz/radius;
        return point;
      });
      const handSeam = new T.Color(0xb4b0a4);
      appendTube([
        [-.040, .006, .078], [-.020, .015, .082],
        [0, .017, .083], [.020, .015, .082], [.040, .006, .078]
      ], .0018, function () { return handSeam; }, 8, 5);

      // Four separate curved tubes form the curled digits around the grip.
      // Their joint ridges are shallow changes in baked vertex colour.
      const digitsStart=positions.length;
      const fingerX = [0.044, 0.015, -0.014, -0.042];
      const fingerRadius = [0.0115, 0.0128, 0.0123, 0.0106];
      const fingerTipY = [.004, .010, .007, -.002];
      // The open pose has a small anatomical fan. The clenched paths below
      // stay fixed so the existing grip fit remains stable.
      const relaxedSplay = [.0044, .0013, -.0006, -.0034];
      for (let finger = 0; finger < 4; finger++) {
        const x = side * fingerX[finger];
        const r = .0249 + fingerRadius[finger];
        const points = [
          [x, -.024, .048], [x, -.036, .025],
          [x, -r, 0], [x, -r * .77, -r * .68],
          [x, -.012, -r], [x, fingerTipY[finger], -r]
        ];
        // The middle finger extends furthest. Keep some curl in the pressure
        // glove and a progressively shorter reach towards the little finger.
        const curl=[.003,0,.009,.022][finger];
        const fan=side*relaxedSplay[finger];
        relaxedPath=[
          [x,-.024,.048],[x+fan*.18,-.05,.042],
          [x+fan*.38,-.073+curl*.18,.039],
          [x+fan*.62,-.095+curl*.31,.027-curl*.37],
          [x+fan*.83,-.112+curl*.68,.013-curl*.50],
          [x+fan,-.116+curl,-.005-curl*.58]
        ];
        appendTube(points, fingerRadius[finger], function (t, angle, point) {
          const front = Math.max(0, Math.min(1, (-point[2] - 0.002) / 0.058));
          const dorsal = Math.max(0, Math.min(1, (point[2] + 0.005) / 0.052));
          const firstJoint = Math.exp(-Math.pow((t - 0.35) / 0.085, 2));
          const secondJoint = Math.exp(-Math.pow((t - 0.68) / 0.080, 2));
          const joint = Math.max(firstJoint, secondJoint);
          const firstFold = Math.exp(-Math.pow((t - 0.43) / 0.030, 2));
          const secondFold = Math.exp(-Math.pow((t - 0.76) / 0.030, 2));
          const crease = Math.max(firstFold, secondFold);
          const ridge = .5 + .5 * Math.cos(4 * angle);
          const padCenter = Math.exp(-Math.pow((t - 0.52) / 0.19, 2));
          // Cream fabric stays over the dorsal knuckles, with a soft bound edge.
          const fabricPanel = Math.min(.98, .055 + dorsal * (.77 + .12 * joint + .06 * padCenter));
          const color = fingerBase.clone().lerp(fingerPanel, fabricPanel);
          // Three separate rubber fields follow the proximal, middle and tip pads.
          const gripA = Math.exp(-Math.pow((t - .21) / .078, 2));
          const gripB = Math.exp(-Math.pow((t - .51) / .080, 2));
          const gripC = Math.exp(-Math.pow((t - .80) / .075, 2));
          const gripSegments = Math.min(1, Math.max(gripA, gripB, .86 * gripC));
          const rubberPad = front * (.20 + .62 * gripSegments + .09 * ridge) * (.86 + .14 * padCenter);
          color.lerp(rubber, rubberPad);
          const outer=smoothRamp((Math.hypot(point[1],point[2])-.035)/.011);
          color.lerp(palmPanel,outer*(1-joint)*.18);
          color.lerp(jointShadow,Math.max(crease*.76,joint*.24));
          const knuckleFace = dorsal * joint * (.36 + .10 * ridge);
          color.lerp(knuckleThread, knuckleFace);
          const across = Math.max(-1, Math.min(1, (point[0] - x) / fingerRadius[finger]));
          const panelEdge = Math.exp(-Math.pow((Math.abs(across) - .78) / .19, 2));
          color.lerp(cuffStitch, panelEdge * (.15 + .10 * dorsal));
          const wear = Math.max(0, Math.sin(t * 23 + finger * 1.3) * Math.cos(angle * 2)) * .025;
          color.lerp(wornLeather, wear);
          return color;
        }, 12, 8, function (t) {
          const firstKnuckle = Math.exp(-Math.pow((t - .35) / .085, 2));
          const secondKnuckle = Math.exp(-Math.pow((t - .68) / .080, 2));
          const firstFold = Math.exp(-Math.pow((t - .43) / .030, 2));
          const secondFold = Math.exp(-Math.pow((t - .76) / .030, 2));
          return 1 + .065 * (firstKnuckle + secondKnuckle) - .045 * (firstFold + secondFold);
        }, function (point, center, t) {
          const firstKnuckle = Math.exp(-Math.pow((t - .35) / .085, 2));
          const secondKnuckle = Math.exp(-Math.pow((t - .68) / .080, 2));
          const padCenter = Math.exp(-Math.pow((t - .52) / .19, 2));
          const digitWidth = [.008, .014, .011, .003][finger];
          const reinforcement = .026 * (firstKnuckle + secondKnuckle) + .014 * padCenter;
          const distalTaper = 1 - .08 * smoothRamp((t-.68)/.32);
          const acrossFinger = (.94 + digitWidth + reinforcement) * distalTaper;
          // Add padding across the hand only. Keep the grip-facing depth fixed.
          point[0] = center.x + (point[0] - center.x) * acrossFinger;
        });
      }

      // The thumb starts beside the index finger and folds back
      // over the barrel. Its end remains within the existing hand anchor.
      const thumbSide = side;
      relaxedPath=null;
      const thumbStart=positions.length;
      appendTube([
        [thumbSide * .040, .018, .057], [thumbSide * .062, .043, .026],
        [thumbSide * .059, .0404, -.003], [thumbSide * .039, .0334, -.0297],
        [thumbSide * .012, .017, -.042]
      ], 0.0165, function (t, angle, point) {
        const pad = Math.exp(-Math.pow((t - 0.58) / 0.20, 2));
        const joint = Math.exp(-Math.pow((t - 0.39) / 0.10, 2));
        const crease = Math.exp(-Math.pow((t - 0.53) / 0.040, 2));
        const front = Math.max(0, Math.min(1, (-point[2] - 0.002) / 0.058));
        const dorsal = Math.max(0, Math.min(1, (point[2] + 0.005) / 0.052));
        const ridge = .5 + .5 * Math.cos(2 * angle);
        const thumbBase = Math.exp(-Math.pow((t - .13) / .17, 2));
        const thumbPanel = Math.min(.97, .10 + dorsal * (.72 + .13 * joint + .08 * thumbBase) + .04 * pad);
        const color = fingerBase.clone().lerp(fingerPanel, thumbPanel);
        const padA = Math.exp(-Math.pow((t - .49) / .12, 2));
        const padB = Math.exp(-Math.pow((t - .79) / .10, 2));
        const gripSegments = Math.max(padA, .84 * padB);
        const rubberPad = front * (.28 + .56 * gripSegments + .10 * ridge);
        color.lerp(rubber, rubberPad);
        color.lerp(jointShadow, Math.max(crease * .68,joint*.24));
        color.lerp(knuckleThread, dorsal * joint * (.28 + .08 * ridge) + front * pad * .08);
        color.lerp(cuffStitch, Math.pow(ridge, 6) * (.065 + .055 * dorsal));
        color.lerp(wornLeather, front * pad * .025);
        return color;
      }, 12, 8, function (t) {
        const knuckle = Math.exp(-Math.pow((t - .39) / .10, 2));
        const fold = Math.exp(-Math.pow((t - .53) / .040, 2));
        const rootPad = Math.exp(-Math.pow(t/.24,2));
        const distalTaper = 1 - .11 * smoothRamp((t-.70)/.30);
        return (1 + .34 * rootPad + .024 * knuckle - .018 * fold) * distalTaper;
      });

      // Release the opposed thumb towards the index finger. Keep the
      // base fixed at the wrist and the closed pose on the handle.
      for(let i=thumbStart;i<positions.length;i+=3){
        const dy=positions[i+1]-.029,dz=positions[i+2]-.052;
        const w=smoothRamp(-dz/.094);
        relaxed.push(positions[i]+thumbSide*.037*w,.029+.530*dy+.848*dz,.052-.848*dy+.530*dz);
      }
      const glove = new T.BufferGeometry();
      glove.setAttribute('position', new T.Float32BufferAttribute(positions, 3));
      glove.setAttribute('color', new T.Float32BufferAttribute(colors, 3));
      glove.setAttribute('uv', new T.Float32BufferAttribute(uvs, 2));
      glove.setIndex(indices);
      glove.computeVertexNormals();
      const clenched=glove.attributes.position.array.slice(digitsStart);
      const gripNormals=Int16Array.from(glove.attributes.normal.array.subarray(digitsStart),v=>Math.round(v*32767));
      glove.computeBoundingBox();
      const bounds=glove.boundingBox.clone();
      glove.attributes.position.array.set(relaxed,digitsStart);
      glove.computeVertexNormals();
      compactSuitArrays(glove);
      glove.computeBoundingBox();
      glove.boundingBox.union(bounds);
      glove.boundingSphere=glove.boundingBox.getBoundingSphere(new T.Sphere());
      const pos=glove.attributes.position,norm=glove.attributes.normal;
      const open=pos.array.slice(digitsStart),openNormals=norm.array.slice(digitsStart);
      // Reuse the two vertex buffers. Only the digits change, and only
      // during pickup and release. The wrist and palm are rigid.
      let previous=-1;
      glove.setGrip=function(weight,object,roll=0,flex=0,splay=0){
        // Hinge about the centre of the glove seal, not the fingertips.
        // Return all three axes to the solved grip before contact.
        const release=1-weight;
        object.rotation.set(flex*release,side*(1.30+roll)*release,side*splay*release,'ZXY');
        object.position.set(0,-.069,-.035).applyQuaternion(object.quaternion);
        object.position.y+=.069;
        object.position.z+=.035;
        if(weight===previous)return;
        previous=weight;
        for(let i=0;i<open.length;i++){
          pos.array[digitsStart+i]=lerp(open[i],clenched[i],weight);
          norm.array[digitsStart+i]=lerp(openNormals[i],gripNormals[i],weight);
        }
        pos.needsUpdate=norm.needsUpdate=true;
      };
      return geometry(glove);
    }

    // Combine indexed parts in local space before either source reaches
    // the GPU. Preserve the normalized byte tints on the pressure sleeves.
    function joinIndexed(parts) {
      const result=geometry(new T.BufferGeometry());
      for (const key of Object.keys(parts[0].attributes)) {
        const source=parts[0].attributes[key];
        const data=new source.array.constructor(parts.reduce((sum,g)=>sum+g.attributes[key].array.length,0));
        let cursor=0;
        for(const g of parts){
          const values=g.attributes[key].array;
          data.set(values,cursor);
          cursor+=values.length;
        }
        result.setAttribute(key,new T.BufferAttribute(data,source.itemSize,source.normalized));
      }
      const indices=new Uint16Array(parts.reduce((sum,g)=>sum+g.index.count,0));
      let offset=0, cursor=0;
      for(const g of parts){
        const faces=g.index.array;
        for(let j=0;j<faces.length;j++)indices[cursor++]=faces[j]+offset;
        offset+=g.attributes.position.count;
        geometries.delete(g);
      }
      result.setIndex(new T.BufferAttribute(indices,1));
      return result;
    }
    function thighPocketGeometry(side) {
      const pocket = geometry(new T.BoxGeometry(2, 2, 2, 12, 16, 2));
      const position = pocket.attributes.position;
      const normal = pocket.attributes.normal;
      const colour = new Uint8Array(position.count * 3);
      const halfX = .059, halfY = .094, corner = .014;
      const pocketYaw=side*.799;
      const atlasU=side>0?.25:.75;
      for (let vertex = 0; vertex < position.count; vertex++) {
        const unitX = position.getX(vertex), unitY = position.getY(vertex), unitZ = position.getZ(vertex);
        const topTaper=1-.055*smoothRamp((unitY+.15)/1.15);
        const localHalfX=halfX*topTaper;
        const coreX = localHalfX - corner, coreY = halfY - corner;
        const rawX = unitX * localHalfX, rawY = unitY * halfY;
        const qx = Math.max(0, Math.abs(rawX) - coreX);
        const qy = Math.max(0, Math.abs(rawY) - coreY);
        const cornerLength = Math.hypot(qx, qy) || 1;
        const roundedX = qx ? Math.sign(rawX) * (coreX + corner * qx / cornerLength) : rawX;
        const roundedY = qy ? Math.sign(rawY) * (coreY + corner * qy / cornerLength) : rawY;
        const a=pocketYaw+roundedX/.117;
        const edge=Math.max(Math.abs(unitX),Math.abs(unitY));
        const binding=edge>.975, trim=edge>.79&&edge<=.975;
        const front=normal.getZ(vertex)<-.45;
        const flap=smoothRamp((unitY-.30)/.17);
        const flapHem=Math.exp(-Math.pow((unitY-.375)/.052,2));
        const outerZip=Math.exp(-Math.pow((unitX-side*.72)/.14,2));
        const zipLine=outerZip*smoothRamp((unitY+.72)/.18)*(1-smoothRamp((unitY-.49)/.15));
        const pull=outerZip*Math.exp(-Math.pow((unitY+.12)/.16,2));
        const gusset=(binding?-.004:trim?.0015:0)
          +.0012*Math.cos(9*unitX+.5*unitY)+.0008*Math.sin(7*unitY+unitX*9)
          +.002*flap-.002*flapHem+.0018*zipLine;
        const faceLift=(1-unitZ)*.5*(.0025*flap+.002*flapHem);
        const r=.105+.010*unitY+(1-unitZ)*(.0145+gusset)+faceLift;
        position.setXYZ(vertex,r*Math.sin(a),roundedY-.026+side*unitX*.008,-r*Math.cos(a));
        let tone;
        if(binding) tone=[13,16,18];
        else if(trim) tone=[104,91,78];
        else if(!front) tone=[28,33,36];
        else if(pull>.45) tone=[228,105,48];
        else if(zipLine>.43) tone=[42,48,50];
        else if(flapHem>.46) tone=[126,115,95];
        else if(flap>.45) tone=[60,62,60];
        else tone=[36,39,40];
        if(front){
          const wear=.5+.5*Math.sin(14*unitY+21*unitX+3*Math.cos(11*unitY));
          const lip=flapHem*.46+.22*wear*(1-smoothRamp((1-Math.abs(unitX))/.24));
          const contact=.41*Math.exp(-Math.pow((unitY-.34)/.12,2));
          const light=1+lip-contact+.052*(wear-.5);
          for(let k=0;k<3;k++)tone[k]=Math.min(255,Math.round(tone[k]*light));
        }
        colour.set(tone,vertex*3);
        // The pocket uses the binding in the thigh print, below the drill.
        // Mirroring the input UV keeps the orange zipper on the outer edge.
        if(front) pocket.attributes.uv.setXY(vertex,
          atlasU+unitX*13/256,(320-(283-unitY*17))/61);
        else pocket.attributes.uv.setXY(vertex,.90,.50);
      }
      pocket.setAttribute('color', new T.BufferAttribute(colour, 3, true));
      pocket.computeVertexNormals();
      return pocket;
    }
    // Worn ivory shells retain the suit's low-contrast surface grain.
    const guardFinish=material(new T.MeshStandardMaterial({
      vertexColors:true,map:suitFabricMap,roughness:.82,metalness:.008,side:T.DoubleSide
    }));
    // The small and full builds use the same seal path with distinct
    // profile resolutions. Only decode the plates for the current preset.
    const suitPlates=[
      mobile?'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ADIANABIADQASgBIADMASQA1ADUASQBLADQANgBKADYATABKADUASwA3ADcASwBNADYAOABMADgATgBMADcATQA5ADkATQBPADgAOgBOADoAUABOADkATwA7ADsATwBRADoAPABQADwAUgBQADsAUQA9AD0AUQBTADwAPgBSAD4AVABSAD0AUwA/AD8AUwBVAD4AQABUAEAAVgBUAD8AVQBBAEEAVQBXAEIARABYAEQAWgBYAEMAWQBFAEUAWQBbAEQARgBaAEYAXABaAEUAWwBHAEcAWwBdAEYASABcAEgAXgBcAEcAXQBJAEkAXQBfAEgASgBeAEoAYABeAEkAXwBLAEsAXwBhAEoATABgAEwAYgBgAEsAYQBNAE0AYQBjAEwATgBiAE4AZABiAE0AYwBPAE8AYwBlAE4AUABkAFAAZgBkAE8AZQBRAFEAZQBnAFAAUgBmAFIAaABmAFEAZwBTAFMAZwBpAFIAVABoAFQAagBoAFMAaQBVAFUAaQBrAFQAVgBqAFYAbABqAFUAawBXAFcAawBtAFgAWgBuAFoAcABuAFkAbwBbAFsAbwBxAFoAXABwAFwAcgBwAFsAcQBdAF0AcQBzAFwAXgByAF4AdAByAF0AcwBfAF8AcwB1AF4AYAB0AGAAdgB0AF8AdQBhAGEAdQB3AGAAYgB2AGIAeAB2AGEAdwBjAGMAdwB5AGIAZAB4AGQAegB4AGMAeQBlAGUAeQB7AGQAZgB6AGYAfAB6AGUAewBnAGcAewB9AGYAaAB8AGgAfgB8AGcAfQBpAGkAfQB/AGgAagB+AGoAgAB+AGkAfwBrAGsAfwCBAGoAbACAAGwAggCAAGsAgQBtAG0AgQCDAG4AcACEAHAAhgCEAG8AhQBxAHEAhQCHAHAAcgCGAHIAiACGAHEAhwBzAHMAhwCJAHIAdACIAHQAigCIAHMAiQB1AHUAiQCLAHQAdgCKAHYAjACKAHUAiwB3AHcAiwCNAHYAeACMAHgAjgCMAHcAjQB5AHkAjQCPAHgAegCOAHoAkACOAHkAjwB7AHsAjwCRAHoAfACQAHwAkgCQAHsAkQB9AH0AkQCTAHwAfgCSAH4AlACSAH0AkwB/AH8AkwCVAH4AgACUAIAAlgCUAH8AlQCBAIEAlQCXAIAAggCWAIIAmACWAIEAlwCDAIMAlwCZAIQAhgCaAIYAnACaAIUAmwCHAIcAmwCdAIYAiACcAIgAngCcAIcAnQCJAIkAnQCfAIgAigCeAIoAoACeAIkAnwCLAIsAnwChAIoAjACgAIwAogCgAIsAoQCNAI0AoQCjAIwAjgCiAI4ApACiAI0AowCPAI8AowClAI4AkACkAJAApgCkAI8ApQCRAJEApQCnAJAAkgCmAJIAqACmAJEApwCTAJMApwCpAJIAlACoAJQAqgCoAJMAqQCVAJUAqQCrAJQAlgCqAJYArACqAJUAqwCXAJcAqwCtAJYAmACsAJgArgCsAJcArQCZAJkArQCvAJoAnACwAJwAsgCwAJsAsQCdAJ0AsQCzAJwAngCyAJ4AtACyAJ0AswCfAJ8AswC1AJ4AoAC0AKAAtgC0AJ8AtQChAKEAtQC3AKAAogC2AKIAuAC2AKEAtwCjAKMAtwC5AKIApAC4AKQAugC4AKMAuQClAKUAuQC7AKQApgC6AKYAvAC6AKUAuwCnAKcAuwC9AKYAqAC8AKgAvgC8AKcAvQCpAKkAvQC/AKgAqgC+AKoAwAC+AKkAvwCrAKsAvwDBAKoArADAAKwAwgDAAKsAwQCtAK0AwQDDAKwArgDCAK4AxADCAK0AwwCvAK8AwwDFAAAAAQACAAIAAQADAAIAAwAEAAQAAwAFAAQABQAGAAYABQAHAAYABwAIAAgABwAJAAgACQAKAAoACQALAAoACwAMAAwACwANAAwADQAOAA4ADQAPAA4ADwAQABAADwARABAAEQASABIAEQATABIAEwAUABQAEwAVABQAFQAqACoAFQArACoAKwBAAEAAKwBBAEAAQQBWAFYAQQBXAFYAVwBsAGwAVwBtAGwAbQCCAIIAbQCDAIIAgwCYAJgAgwCZAJgAmQCuAK4AmQCvAK4ArwDEAMQArwDFAMQAxQDCAMIAxQDDAMIAwwDAAMAAwwDBAMAAwQC+AL4AwQC/AL4AvwC8ALwAvwC9ALwAvQC6ALoAvQC7ALoAuwC4ALgAuwC5ALgAuQC2ALYAuQC3ALYAtwC0ALQAtwC1ALQAtQCyALIAtQCzALIAswCwALAAswCxALAAsQCaAJoAsQCbAJoAmwCEAIQAmwCFAIQAhQBuAG4AhQBvAG4AbwBYAFgAbwBZAFgAWQBCAEIAWQBDAEIAQwAsACwAQwAtACwALQAWABYALQAXABYAFwAAAAAAFwABAMYAxwDOAMcAzwDOAMcAyADPAMgA0ADPAMgAyQDQAMkA0QDQAMkAygDRAMoA0gDRAMoAywDSAMsA0wDSAMsAzADTAMwA1ADTAMwAzQDUAM0A1QDUAM0AxgDVAMYAzgDVAM4AzwDWAM8A1wDWAM8A0ADXANAA2ADXANAA0QDYANEA2QDYANEA0gDZANIA2gDZANIA0wDaANMA2wDaANMA1ADbANQA3ADbANQA1QDcANUA3QDcANUAzgDdAM4A1gDdANYA1wDeANcA2ADeANgA2QDeANkA2gDeANoA2wDeANsA3ADeANwA3QDeAN0A1gDeAN8A4ADhAN8A4QDiAOMA5ADlAOMA5QDmAOcA6ADpAOcA6QDqAOcA6gDrAOcA6wDsAOcA7ADtAO4A7wDwAO4A8ADxAO4A8QDyAO4A8gDzAO4A8wD0APUA9gD3APUA9wD4APkA+gD7APkA+wD8AP0A/gD/AP0A/wAAAQEBAgEDAQEBAwEEAQUBBgEHAQUBBwEIAQkBCgELAQkBCwEMAQ0BDgEPAQ0BDwEQAREBEgETAREBEwEUAQ==':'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pAME1QbV/p4iCGOlPgStBgj/niIIZKWSBHIGKf+eIghkpu0ELAYx/54iCGWoCgRkBoD9ExcXXqeXBGQGhf8TFxdmpykF9AV//xMXF2aplgT0BV/9ExcXXqlbBE4Gjf2eIghep8QETgZn/54iCGWnHQUKBmP/niIIZaixBAoGef2eIgheqIIB0AfJ/hMXF2KchQHQB9n+ExcXY5x3AxwHsv4TFxdio3YDHAea/hMXF2KjKgKEB7X+niIIYp4sAoQHwP6eIghintcD8Qah/p4iCGKk1wPxBpD+niIIYqR/AbwHL/4TFxdfnAIBCAhU/hMXF2CbCgNEBzH+ExcXYKK0A/QGFf4TFxdgpEYCdAdF/p4iCGCeqQG2B1z+niIIYJyYAxIHRv6eIghgowwE0AYx/p4iCGClPwEICHX/ExcXZpvAAbwHbP8TFxdmnMQD9AYo/xMXF2SkHwNEBzD/ExcXZKLTAbYHNP+eIghknGoCdAcr/54iCGSeDQTQBvL+niIIY6WbAxIH+/6eIghjowAAAgAeAAIAIAAeAAEAHwADAAMAHwAhAAIABAAgAAQAIgAgAAMAIQAFAAUAIQAjAAQABgAiAAYAJAAiAAUAIwAHAAcAIwAlAAYACAAkAAgAJgAkAAcAJQAJAAkAJQAnAAgACgAmAAoAKAAmAAkAJwALAAsAJwApAAoADAAoAAwAKgAoAAsAKQANAA0AKQArAAwADgAqAA4ALAAqAA0AKwAPAA8AKwAtAA4AEAAsABAALgAsAA8ALQARABEALQAvABAAEgAuABIAMAAuABEALwATABMALwAxABIAFAAwABQAMgAwABMAMQAVABUAMQAzABQAFgAyABYANAAyABUAMwAXABcAMwA1ABYAGAA0ABgANgA0ABcANQAZABkANQA3ABgAGgA2ABoAOAA2ABkANwAbABsANwA5ABoAHAA4ABwAOgA4ABsAOQAdAB0AOQA7AB4AIAA8ACAAPgA8AB8APQAhACEAPQA/ACAAIgA+ACIAQAA+ACEAPwAjACMAPwBBACIAJABAACQAQgBAACMAQQAlACUAQQBDACQAJgBCACYARABCACUAQwAnACcAQwBFACYAKABEACgARgBEACcARQApACkARQBHACgAKgBGACoASABGACkARwArACsARwBJACoALABIACwASgBIACsASQAtAC0ASQBLACwALgBKAC4ATABKAC0ASwAvAC8ASwBNAC4AMABMADAATgBMAC8ATQAxADEATQBPADAAMgBOADIAUABOADEATwAzADMATwBRADIANABQADQAUgBQADMAUQA1ADUAUQBTADQANgBSADYAVABSADUAUwA3ADcAUwBVADYAOABUADgAVgBUADcAVQA5ADkAVQBXADgAOgBWADoAWABWADkAVwA7ADsAVwBZADwAPgBaAD4AXABaAD0AWwA/AD8AWwBdAD4AQABcAEAAXgBcAD8AXQBBAEEAXQBfAEAAQgBeAEIAYABeAEEAXwBDAEMAXwBhAEIARABgAEQAYgBgAEMAYQBFAEUAYQBjAEQARgBiAEYAZABiAEUAYwBHAEcAYwBlAEYASABkAEgAZgBkAEcAZQBJAEkAZQBnAEgASgBmAEoAaABmAEkAZwBLAEsAZwBpAEoATABoAEwAagBoAEsAaQBNAE0AaQBrAEwATgBqAE4AbABqAE0AawBPAE8AawBtAE4AUABsAFAAbgBsAE8AbQBRAFEAbQBvAFAAUgBuAFIAcABuAFEAbwBTAFMAbwBxAFIAVABwAFQAcgBwAFMAcQBVAFUAcQBzAFQAVgByAFYAdAByAFUAcwBXAFcAcwB1AFYAWAB0AFgAdgB0AFcAdQBZAFkAdQB3AFoAXAB4AFwAegB4AFsAeQBdAF0AeQB7AFwAXgB6AF4AfAB6AF0AewBfAF8AewB9AF4AYAB8AGAAfgB8AF8AfQBhAGEAfQB/AGAAYgB+AGIAgAB+AGEAfwBjAGMAfwCBAGIAZACAAGQAggCAAGMAgQBlAGUAgQCDAGQAZgCCAGYAhACCAGUAgwBnAGcAgwCFAGYAaACEAGgAhgCEAGcAhQBpAGkAhQCHAGgAagCGAGoAiACGAGkAhwBrAGsAhwCJAGoAbACIAGwAigCIAGsAiQBtAG0AiQCLAGwAbgCKAG4AjACKAG0AiwBvAG8AiwCNAG4AcACMAHAAjgCMAG8AjQBxAHEAjQCPAHAAcgCOAHIAkACOAHEAjwBzAHMAjwCRAHIAdACQAHQAkgCQAHMAkQB1AHUAkQCTAHQAdgCSAHYAlACSAHUAkwB3AHcAkwCVAHgAegCWAHoAmACWAHkAlwB7AHsAlwCZAHoAfACYAHwAmgCYAHsAmQB9AH0AmQCbAHwAfgCaAH4AnACaAH0AmwB/AH8AmwCdAH4AgACcAIAAngCcAH8AnQCBAIEAnQCfAIAAggCeAIIAoACeAIEAnwCDAIMAnwChAIIAhACgAIQAogCgAIMAoQCFAIUAoQCjAIQAhgCiAIYApACiAIUAowCHAIcAowClAIYAiACkAIgApgCkAIcApQCJAIkApQCnAIgAigCmAIoAqACmAIkApwCLAIsApwCpAIoAjACoAIwAqgCoAIsAqQCNAI0AqQCrAIwAjgCqAI4ArACqAI0AqwCPAI8AqwCtAI4AkACsAJAArgCsAI8ArQCRAJEArQCvAJAAkgCuAJIAsACuAJEArwCTAJMArwCxAJIAlACwAJQAsgCwAJMAsQCVAJUAsQCzAJYAmAC0AJgAtgC0AJcAtQCZAJkAtQC3AJgAmgC2AJoAuAC2AJkAtwCbAJsAtwC5AJoAnAC4AJwAugC4AJsAuQCdAJ0AuQC7AJwAngC6AJ4AvAC6AJ0AuwCfAJ8AuwC9AJ4AoAC8AKAAvgC8AJ8AvQChAKEAvQC/AKAAogC+AKIAwAC+AKEAvwCjAKMAvwDBAKIApADAAKQAwgDAAKMAwQClAKUAwQDDAKQApgDCAKYAxADCAKUAwwCnAKcAwwDFAKYAqADEAKgAxgDEAKcAxQCpAKkAxQDHAKgAqgDGAKoAyADGAKkAxwCrAKsAxwDJAKoArADIAKwAygDIAKsAyQCtAK0AyQDLAKwArgDKAK4AzADKAK0AywCvAK8AywDNAK4AsADMALAAzgDMAK8AzQCxALEAzQDPALAAsgDOALIA0ADOALEAzwCzALMAzwDRALQAtgDSALYA1ADSALUA0wC3ALcA0wDVALYAuADUALgA1gDUALcA1QC5ALkA1QDXALgAugDWALoA2ADWALkA1wC7ALsA1wDZALoAvADYALwA2gDYALsA2QC9AL0A2QDbALwAvgDaAL4A3ADaAL0A2wC/AL8A2wDdAL4AwADcAMAA3gDcAL8A3QDBAMEA3QDfAMAAwgDeAMIA4ADeAMEA3wDDAMMA3wDhAMIAxADgAMQA4gDgAMMA4QDFAMUA4QDjAMQAxgDiAMYA5ADiAMUA4wDHAMcA4wDlAMYAyADkAMgA5gDkAMcA5QDJAMkA5QDnAMgAygDmAMoA6ADmAMkA5wDLAMsA5wDpAMoAzADoAMwA6gDoAMsA6QDNAM0A6QDrAMwAzgDqAM4A7ADqAM0A6wDPAM8A6wDtAM4A0ADsANAA7gDsAM8A7QDRANEA7QDvANIA1ADwANQA8gDwANMA8QDVANUA8QDzANQA1gDyANYA9ADyANUA8wDXANcA8wD1ANYA2AD0ANgA9gD0ANcA9QDZANkA9QD3ANgA2gD2ANoA+AD2ANkA9wDbANsA9wD5ANoA3AD4ANwA+gD4ANsA+QDdAN0A+QD7ANwA3gD6AN4A/AD6AN0A+wDfAN8A+wD9AN4A4AD8AOAA/gD8AN8A/QDhAOEA/QD/AOAA4gD+AOIAAAH+AOEA/wDjAOMA/wABAeIA5AAAAeQAAgEAAeMAAQHlAOUAAQEDAeQA5gACAeYABAECAeUAAwHnAOcAAwEFAeYA6AAEAegABgEEAecABQHpAOkABQEHAegA6gAGAeoACAEGAekABwHrAOsABwEJAeoA7AAIAewACgEIAesACQHtAO0ACQELAewA7gAKAe4ADAEKAe0ACwHvAO8ACwENAfAA8gAOAfIAEAEOAfEADwHzAPMADwERAfIA9AAQAfQAEgEQAfMAEQH1APUAEQETAfQA9gASAfYAFAESAfUAEwH3APcAEwEVAfYA+AAUAfgAFgEUAfcAFQH5APkAFQEXAfgA+gAWAfoAGAEWAfkAFwH7APsAFwEZAfoA/AAYAfwAGgEYAfsAGQH9AP0AGQEbAfwA/gAaAf4AHAEaAf0AGwH/AP8AGwEdAf4AAAEcAQABHgEcAf8AHQEBAQEBHQEfAQABAgEeAQIBIAEeAQEBHwEDAQMBHwEhAQIBBAEgAQQBIgEgAQMBIQEFAQUBIQEjAQQBBgEiAQYBJAEiAQUBIwEHAQcBIwElAQYBCAEkAQgBJgEkAQcBJQEJAQkBJQEnAQgBCgEmAQoBKAEmAQkBJwELAQsBJwEpAQoBDAEoAQwBKgEoAQsBKQENAQ0BKQErAQ4BEAEsARABLgEsAQ8BLQERAREBLQEvARABEgEuARIBMAEuAREBLwETARMBLwExARIBFAEwARQBMgEwARMBMQEVARUBMQEzARQBFgEyARYBNAEyARUBMwEXARcBMwE1ARYBGAE0ARgBNgE0ARcBNQEZARkBNQE3ARgBGgE2ARoBOAE2ARkBNwEbARsBNwE5ARoBHAE4ARwBOgE4ARsBOQEdAR0BOQE7ARwBHgE6AR4BPAE6AR0BOwEfAR8BOwE9AR4BIAE8ASABPgE8AR8BPQEhASEBPQE/ASABIgE+ASIBQAE+ASEBPwEjASMBPwFBASIBJAFAASQBQgFAASMBQQElASUBQQFDASQBJgFCASYBRAFCASUBQwEnAScBQwFFASYBKAFEASgBRgFEAScBRQEpASkBRQFHASgBKgFGASoBSAFGASkBRwErASsBRwFJASwBLgFKAS4BTAFKAS0BSwEvAS8BSwFNAS4BMAFMATABTgFMAS8BTQExATEBTQFPATABMgFOATIBUAFOATEBTwEzATMBTwFRATIBNAFQATQBUgFQATMBUQE1ATUBUQFTATQBNgFSATYBVAFSATUBUwE3ATcBUwFVATYBOAFUATgBVgFUATcBVQE5ATkBVQFXATgBOgFWAToBWAFWATkBVwE7ATsBVwFZAToBPAFYATwBWgFYATsBWQE9AT0BWQFbATwBPgFaAT4BXAFaAT0BWwE/AT8BWwFdAT4BQAFcAUABXgFcAT8BXQFBAUEBXQFfAUABQgFeAUIBYAFeAUEBXwFDAUMBXwFhAUIBRAFgAUQBYgFgAUMBYQFFAUUBYQFjAUQBRgFiAUYBZAFiAUUBYwFHAUcBYwFlAUYBSAFkAUgBZgFkAUcBZQFJAUkBZQFnAQAAAQACAAIAAQADAAIAAwAEAAQAAwAFAAQABQAGAAYABQAHAAYABwAIAAgABwAJAAgACQAKAAoACQALAAoACwAMAAwACwANAAwADQAOAA4ADQAPAA4ADwAQABAADwARABAAEQASABIAEQATABIAEwAUABQAEwAVABQAFQAWABYAFQAXABYAFwAYABgAFwAZABgAGQAaABoAGQAbABoAGwAcABwAGwAdABwAHQA6ADoAHQA7ADoAOwBYAFgAOwBZAFgAWQB2AHYAWQB3AHYAdwCUAJQAdwCVAJQAlQCyALIAlQCzALIAswDQANAAswDRANAA0QDuAO4A0QDvAO4A7wAMAQwB7wANAQwBDQEqASoBDQErASoBKwFIAUgBKwFJAUgBSQFmAWYBSQFnAWYBZwFkAWQBZwFlAWQBZQFiAWIBZQFjAWIBYwFgAWABYwFhAWABYQFeAV4BYQFfAV4BXwFcAVwBXwFdAVwBXQFaAVoBXQFbAVoBWwFYAVgBWwFZAVgBWQFWAVYBWQFXAVYBVwFUAVQBVwFVAVQBVQFSAVIBVQFTAVIBUwFQAVABUwFRAVABUQFOAU4BUQFPAU4BTwFMAUwBTwFNAUwBTQFKAUoBTQFLAUoBSwEsASwBSwEtASwBLQEOAQ4BLQEPAQ4BDwHwAPAADwHxAPAA8QDSANIA8QDTANIA0wC0ALQA0wC1ALQAtQCWAJYAtQCXAJYAlwB4AHgAlwB5AHgAeQBaAFoAeQBbAFoAWwA8ADwAWwA9ADwAPQAeAB4APQAfAB4AHwAAAAAAHwABAGgBaQFwAWkBcQFwAWkBagFxAWoBcgFxAWoBawFyAWsBcwFyAWsBbAFzAWwBdAFzAWwBbQF0AW0BdQF0AW0BbgF1AW4BdgF1AW4BbwF2AW8BdwF2AW8BaAF3AWgBcAF3AXABcQF4AXEBeQF4AXEBcgF5AXIBegF5AXIBcwF6AXMBewF6AXMBdAF7AXQBfAF7AXQBdQF8AXUBfQF8AXUBdgF9AXYBfgF9AXYBdwF+AXcBfwF+AXcBcAF/AXABeAF/AXgBeQGAAXkBegGAAXoBewGAAXsBfAGAAXwBfQGAAX0BfgGAAX4BfwGAAX8BeAGAAYEBggGDAYEBgwGEAYUBhgGHAYUBhwGIAYkBigGLAYkBiwGMAYkBjAGNAYkBjQGOAYkBjgGPAYkBjwGQAYkBkAGRAYkBkQGSAZMBlAGVAZMBlQGWAZMBlgGXAZMBlwGYAZMBmAGZAZMBmQGaAZMBmgGbAZMBmwGcAZ0BngGfAZ0BnwGgAaEBogGjAaEBowGkAaUBpgGnAaUBpwGoAakBqgGrAakBqwGsAa0BrgGvAa0BrwGwAbEBsgGzAbEBswG0AbUBtgG3AbUBtwG4AbkBugG7AbkBuwG8AQ==',
      mobile?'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/YD8oPYXGxtWul79Yvyy9hcbG1a6QP0Y/MD2FxsbVrpe/c77wfYXGxtWuaj9sPu29hcbG1a58v3O+6X2FxsbVrmS/QT82PYOERFWusX9IPzM9g4REVa6vv0s/Mz2DhERVrqL/RD82PYOERFWulgCGPzY9pSMelq6gAIY/OL2Gx0cWrp0AjT83PYbHRxaulgCQPzW9hsdHFq6PAI0/NL2Gx0cWrowAhj80/YbHRxaujwC/PvY9hsdHFq6WALw+972Gx0cWrp0Avz74vYbHRxauqMCGPzX9klMSVq6jQJN/M32SUxJWrpYAmP8wPZJTElauiMCTfy59klMSVq6DQIY/Lv2SUxJWbojAuP7xPZJTElauVgCzfvQ9klMSVq5jQLj+9j2SUxJWrnAAhj8wPYXGxtauqICYvyy9hcbG1q6WAKA/KD2FxsbWroOAmL8lfYXGxtZuvABGPyY9hcbG1m6DgLO+6X2FxsbWblYArD7tvYXGxtauaICzvvB9hcbG1q5QgIE/ND2DhERWrp1AiD81/YOERFaum4CLPzU9g4REVq6OwIQ/M32DhERWroAAA4AAgAOABAAAgABAAMADwAPAAMAEQACABAABAAQABIABAADAAUAEQARAAUAEwAEABIABgASABQABgAFAAcAEwATAAcAFQAGABQACAAUABYACAAHAAkAFQAVAAkAFwAIABYACgAWABgACgAJAAsAFwAXAAsAGQAKABgADAAYABoADAALAA0AGQAZAA0AGwAOABwAEAAcAB4AEAAPABEAHQAdABEAHwAQAB4AEgAeACAAEgARABMAHwAfABMAIQASACAAFAAgACIAFAATABUAIQAhABUAIwAUACIAFgAiACQAFgAVABcAIwAjABcAJQAWACQAGAAkACYAGAAXABkAJQAlABkAJwAYACYAGgAmACgAGgAZABsAJwAnABsAKQAcACoAHgAqACwAHgAdAB8AKwArAB8ALQAeACwAIAAsAC4AIAAfACEALQAtACEALwAgAC4AIgAuADAAIgAhACMALwAvACMAMQAiADAAJAAwADIAJAAjACUAMQAxACUAMwAkADIAJgAyADQAJgAlACcAMwAzACcANQAmADQAKAA0ADYAKAAnACkANQA1ACkANwAqADgALAA4ADoALAArAC0AOQA5AC0AOwAsADoALgA6ADwALgAtAC8AOwA7AC8APQAuADwAMAA8AD4AMAAvADEAPQA9ADEAPwAwAD4AMgA+AEAAMgAxADMAPwA/ADMAQQAyAEAANABAAEIANAAzADUAQQBBADUAQwA0AEIANgBCAEQANgA1ADcAQwBDADcARQA4AEYAOgBGAEgAOgA5ADsARwBHADsASQA6AEgAPABIAEoAPAA7AD0ASQBJAD0ASwA8AEoAPgBKAEwAPgA9AD8ASwBLAD8ATQA+AEwAQABMAE4AQAA/AEEATQBNAEEATwBAAE4AQgBOAFAAQgBBAEMATwBPAEMAUQBCAFAARABQAFIARABDAEUAUQBRAEUAUwBGAFQASABUAFYASABHAEkAVQBVAEkAVwBIAFYASgBWAFgASgBJAEsAVwBXAEsAWQBKAFgATABYAFoATABLAE0AWQBZAE0AWwBMAFoATgBaAFwATgBNAE8AWwBbAE8AXQBOAFwAUABcAF4AUABPAFEAXQBdAFEAXwBQAF4AUgBeAGAAUgBRAFMAXwBfAFMAYQAAAAIAAQACAAMAAQACAAQAAwAEAAUAAwAEAAYABQAGAAcABQAGAAgABwAIAAkABwAIAAoACQAKAAsACQAKAAwACwAMAA0ACwAMABoADQAaABsADQAaACgAGwAoACkAGwAoADYAKQA2ADcAKQA2AEQANwBEAEUANwBEAFIARQBSAFMARQBSAGAAUwBgAGEAUwBgAF4AYQBeAF8AYQBeAFwAXwBcAF0AXwBcAFoAXQBaAFsAXQBaAFgAWwBYAFkAWwBYAFYAWQBWAFcAWQBWAFQAVwBUAFUAVwBUAEYAVQBGAEcAVQBGADgARwA4ADkARwA4ACoAOQAqACsAOQAqABwAKwAcAB0AKwAcAA4AHQAOAA8AHQAOAAAADwAAAAEADwBiAGQAYwBiAGUAZABiAGYAZQBiAGcAZgBiAGgAZwBiAGkAaABiAGoAaQBiAGsAagBiAGwAawBiAG0AbABiAG4AbQBiAG8AbgBiAHAAbwBiAGMAcABjAGQAcQBkAHIAcQBkAGUAcgBlAHMAcgBlAGYAcwBmAHQAcwBmAGcAdABnAHUAdABnAGgAdQBoAHYAdQBoAGkAdgBpAHcAdgBpAGoAdwBqAHgAdwBqAGsAeABrAHkAeABrAGwAeQBsAHoAeQBsAG0AegBtAHsAegBtAG4AewBuAHwAewBuAG8AfABvAH0AfABvAHAAfQBwAH4AfQBwAGMAfgBjAHEAfgBxAHIAfwByAIAAfwByAHMAgABzAIEAgABzAHQAgQB0AIIAgQB0AHUAggB1AIMAggB1AHYAgwB2AIQAgwB2AHcAhAB3AIUAhAB3AHgAhQB4AIYAhQB4AHkAhgB5AIcAhgB5AHoAhwB6AIgAhwB6AHsAiAB7AIkAiAB7AHwAiQB8AIoAiQB8AH0AigB9AIsAigB9AH4AiwB+AIwAiwB+AHEAjABxAH8AjAB/AIAAjQCAAI4AjQCAAIEAjgCBAI8AjgCBAIIAjwCCAJAAjwCCAIMAkACDAJEAkACDAIQAkQCEAJIAkQCEAIUAkgCFAJMAkgCFAIYAkwCGAJQAkwCGAIcAlACHAJUAlACHAIgAlQCIAJYAlQCIAIkAlgCJAJcAlgCJAIoAlwCKAJgAlwCKAIsAmACLAJkAmACLAIwAmQCMAJoAmQCMAH8AmgB/AI0AmgCNAI4AmwCOAJwAmwCOAI8AnACPAJ0AnACPAJAAnQCQAJ4AnQCQAJEAngCRAJ8AngCRAJIAnwCSAKAAnwCSAJMAoACTAKEAoACTAJQAoQCUAKIAoQCUAJUAogCVAKMAogCVAJYAowCWAKQAowCWAJcApACXAKUApACXAJgApQCYAKYApQCYAJkApgCZAKcApgCZAJoApwCaAKgApwCaAI0AqACNAJsAqACbAJwAqQCcAKoAqQCcAJ0AqgCdAKsAqgCdAJ4AqwCeAKwAqwCeAJ8ArACfAK0ArACfAKAArQCgAK4ArQCgAKEArgChAK8ArgChAKIArwCiALAArwCiAKMAsACjALEAsACjAKQAsQCkALIAsQCkAKUAsgClALMAsgClAKYAswCmALQAswCmAKcAtACnALUAtACnAKgAtQCoALYAtQCoAJsAtgCbAKkAtgC3AL4AuAC+AL8AuAC4AL8AuQC/AMAAuQC5AMAAugDAAMEAugC6AMEAuwDBAMIAuwC7AMIAvADCAMMAvAC8AMMAvQDDAMQAvQC+AMUAvwDFAMYAvwC/AMYAwADGAMcAwADAAMcAwQDHAMgAwQDBAMgAwgDIAMkAwgDCAMkAwwDJAMoAwwDDAMoAxADKAMsAxADMANMAzQDTANQAzQDNANQAzgDUANUAzgDOANUAzwDVANYAzwDPANYA0ADWANcA0ADQANcA0QDXANgA0QDRANgA0gDYANkA0gDTANoA1ADaANsA1ADUANsA1QDbANwA1QDVANwA1gDcAN0A1gDWAN0A1wDdAN4A1wDXAN4A2ADeAN8A2ADYAN8A2QDfAOAA2QDhAOYA4gDmAOcA4gDiAOcA4wDnAOgA4wDjAOgA5ADoAOkA5ADkAOkA5QDpAOoA5QDmAOsA5wDrAOwA5wDnAOwA6ADsAO0A6ADoAO0A6QDtAO4A6QDpAO4A6gDuAO8A6gDrAPAA7ADwAPEA7ADsAPEA7QDxAPIA7QDtAPIA7gDyAPMA7gDuAPMA7wDzAPQA7wDwAPUA8QD1APYA8QDxAPYA8gD2APcA8gDyAPcA8wD3APgA8wDzAPgA9AD4APkA9AD6APwA+wD6AP0A/AD6AP4A/QD6AP8A/gD6AAAB/wD6AAEBAAH6AAIBAQH6APsAAgH7APwAAwH8AAQBAwH8AP0ABAH9AAUBBAH9AP4ABQH+AAYBBQH+AP8ABgH/AAcBBgH/AAABBwEAAQgBBwEAAQEBCAEBAQkBCAEBAQIBCQECAQoBCQECAfsACgH7AAMBCgEDAQQBCwEEAQwBCwEEAQUBDAEFAQ0BDAEFAQYBDQEGAQ4BDQEGAQcBDgEHAQ8BDgEHAQgBDwEIARABDwEIAQkBEAEJAREBEAEJAQoBEQEKARIBEQEKAQMBEgEDAQsBEgETARUBFAETARYBFQEXARkBGAEXARoBGQEXARsBGgEXARwBGwEXAR0BHAEXAR4BHQEXAR8BHgEXARgBHwEYARkBIAEZASEBIAEZARoBIQEaASIBIQEaARsBIgEbASMBIgEbARwBIwEcASQBIwEcAR0BJAEdASUBJAEdAR4BJQEeASYBJQEeAR8BJgEfAScBJgEfARgBJwEYASABJwEgASEBKAEhASkBKAEhASIBKQEiASoBKQEiASMBKgEjASsBKgEjASQBKwEkASwBKwEkASUBLAElAS0BLAElASYBLQEmAS4BLQEmAScBLgEnAS8BLgEnASABLwEgASgBLwEwATIBMQEwATMBMgE0ATYBNQE0ATcBNgE0ATgBNwE0ATkBOAE0AToBOQE0ATsBOgE0ATwBOwE0ATUBPAE1ATYBPQE2AT4BPQE2ATcBPgE3AT8BPgE3ATgBPwE4AUABPwE4ATkBQAE5AUEBQAE5AToBQQE6AUIBQQE6ATsBQgE7AUMBQgE7ATwBQwE8AUQBQwE8ATUBRAE1AT0BRAE9AT4BRQE+AUYBRQE+AT8BRgE/AUcBRgE/AUABRwFAAUgBRwFAAUEBSAFBAUkBSAFBAUIBSQFCAUoBSQFCAUMBSgFDAUsBSgFDAUQBSwFEAUwBSwFEAT0BTAE9AUUBTAFNAU8BTgFNAVABTwFRAVMBUgFRAVQBUwFRAVUBVAFRAVYBVQFRAVcBVgFRAVgBVwFRAVkBWAFRAVIBWQFSAVMBWgFTAVsBWgFTAVQBWwFUAVwBWwFUAVUBXAFVAV0BXAFVAVYBXQFWAV4BXQFWAVcBXgFXAV8BXgFXAVgBXwFYAWABXwFYAVkBYAFZAWEBYAFZAVIBYQFSAVoBYQFaAVsBYgFbAWMBYgFbAVwBYwFcAWQBYwFcAV0BZAFdAWUBZAFdAV4BZQFeAWYBZQFeAV8BZgFfAWcBZgFfAWABZwFgAWgBZwFgAWEBaAFhAWkBaAFhAVoBaQFaAWIBaQFqAWwBawFqAW0BbAE=':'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HAAsAC4AHAAbAB0ALQAtAB0ALwAcAC4AHgAuADAAHgAdAB8ALwAvAB8AMQAeADAAIAAwADIAIAAfACEAMQAxACEAMwAgADIAIgAyADQAIgAhACMAMwAzACMANQAkADYAJgA2ADgAJgAlACcANwA3ACcAOQAmADgAKAA4ADoAKAAnACkAOQA5ACkAOwAoADoAKgA6ADwAKgApACsAOwA7ACsAPQAqADwALAA8AD4ALAArAC0APQA9AC0APwAsAD4ALgA+AEAALgAtAC8APwA/AC8AQQAuAEAAMABAAEIAMAAvADEAQQBBADEAQwAwAEIAMgBCAEQAMgAxADMAQwBDADMARQAyAEQANABEAEYANAAzADUARQBFADUARwA2AEgAOABIAEoAOAA3ADkASQBJADkASwA4AEoAOgBKAEwAOgA5ADsASwBLADsATQA6AEwAPABMAE4APAA7AD0ATQBNAD0ATwA8AE4APgBOAFAAPgA9AD8ATwBPAD8AUQA+AFAAQABQAFIAQAA/AEEAUQBRAEEAUwBAAFIAQgBSAFQAQgBBAEMAUwBTAEMAVQBCAFQARABUAFYARABDAEUAVQBVAEUAVwBEAFYARgBWAFgARgBFAEcAVwBXAEcAWQBIAFoASgBaAFwASgBJAEsAWwBbAEsAXQBKAFwATABcAF4ATABLAE0AXQBdAE0AXwBMAF4ATgBeAGAATgBNAE8AXwBfAE8AYQBOAGAAUABgAGIAUABPAFEAYQBhAFEAYwBQAGIAUgBiAGQAUgBRAFMAYwBjAFMAZQBSAGQAVABkAGYAVABTAFUAZQBlAFUAZwBUAGYAVgBmAGgAVgBVAFcAZwBnAFcAaQBWAGgAWABoAGoAWABXAFkAaQBpAFkAawBaAGwAXABsAG4AXABbAF0AbQBtAF0AbwBcAG4AXgBuAHAAXgBdAF8AbwBvAF8AcQBeAHAAYABwAHIAYABfAGEAcQBxAGEAcwBgAHIAYgByAHQAYgBhAGMAcwBzAGMAdQBiAHQAZAB0AHYAZABjAGUAdQB1AGUAdwBkAHYAZgB2AHgAZgBlAGcAdwB3AGcAeQBmAHgAaAB4AHoAaABnAGkAeQB5AGkAewBoAHoAagB6AHwAagBpAGsAewB7AGsAfQBsAH4AbgB+AIAAbgBtAG8AfwB/AG8AgQBuAIAAcACAAIIAcABvAHEAgQCBAHEAgwBwAIIAcgCCAIQAcgBxAHMAgwCDAHMAhQByAIQAdACEAIYAdABzAHUAhQCFAHUAhwB0AIYAdgCGAIgAdgB1AHcAhwCHAHcAiQB2AIgAeACIAIoAeAB3AHkAiQCJAHkAiwB4AIoAegCKAIwAegB5AHsAiwCLAHsAjQB6AIwAfACMAI4AfAB7AH0AjQCNAH0AjwB+AJAAgACQAJIAgAB/AIEAkQCRAIEAkwCAAJIAggCSAJQAggCBAIMAkwCTAIMAlQCCAJQAhACUAJYAhACDAIUAlQCVAIUAlwCEAJYAhgCWAJgAhgCFAIcAlwCXAIcAmQCGAJgAiACYAJoAiACHAIkAmQCZAIkAmwCIAJoAigCaAJwAigCJAIsAmwCbAIsAnQCKAJwAjACcAJ4AjACLAI0AnQCdAI0AnwCMAJ4AjgCeAKAAjgCNAI8AnwCfAI8AoQAAAAIAAQACAAMAAQACAAQAAwAEAAUAAwAEAAYABQAGAAcABQAGAAgABwAIAAkABwAIAAoACQAKAAsACQAKAAwACwAMAA0ACwAMAA4ADQAOAA8ADQAOABAADwAQABEADwAQACIAEQAiACMAEQAiADQAIwA0ADUAIwA0AEYANQBGAEcANQBGAFgARwBYAFkARwBYAGoAWQBqAGsAWQBqAHwAawB8AH0AawB8AI4AfQCOAI8AfQCOAKAAjwCgAKEAjwCgAJ4AoQCeAJ8AoQCeAJwAnwCcAJ0AnwCcAJoAnQCaAJsAnQCaAJgAmwCYAJkAmwCYAJYAmQCWAJcAmQCWAJQAlwCUAJUAlwCUAJIAlQCSAJMAlQCSAJAAkwCQAJEAkwCQAH4AkQB+AH8AkQB+AGwAfwBsAG0AfwBsAFoAbQBaAFsAbQBaAEgAWwBIAEkAWwBIADYASQA2ADcASQA2ACQANwAkACUANwAkABIAJQASABMAJQASAAAAEwAAAAEAEwCiAKQAowCiAKUApACiAKYApQCiAKcApgCiAKgApwCiAKkAqACiAKoAqQCiAKsAqgCiAKwAqwCiAK0ArACiAK4ArQCiAK8ArgCiALAArwCiALEAsACiALIAsQCiAKMAsgCjAKQAswCkALQAswCkAKUAtAClALUAtAClAKYAtQCmALYAtQCmAKcAtgCnALcAtgCnAKgAtwCoALgAtwCoAKkAuACpALkAuACpAKoAuQCqALoAuQCqAKsAugCrALsAugCrAKwAuwCsALwAuwCsAK0AvACtAL0AvACtAK4AvQCuAL4AvQCuAK8AvgCvAL8AvgCvALAAvwCwAMAAvwCwALEAwACxAMEAwACxALIAwQCyAMIAwQCyAKMAwgCjALMAwgCzALQAwwC0AMQAwwC0ALUAxAC1AMUAxAC1ALYAxQC2AMYAxQC2ALcAxgC3AMcAxgC3ALgAxwC4AMgAxwC4ALkAyAC5AMkAyAC5ALoAyQC6AMoAyQC6ALsAygC7AMsAygC7ALwAywC8AMwAywC8AL0AzAC9AM0AzAC9AL4AzQC+AM4AzQC+AL8AzgC/AM8AzgC/AMAAzwDAANAAzwDAAMEA0ADBANEA0ADBAMIA0QDCANIA0QDCALMA0gCzAMMA0gDDAMQA0wDEANQA0wDEAMUA1ADFANUA1ADFAMYA1QDGANYA1QDGAMcA1gDHANcA1gDHAMgA1wDIANgA1wDIAMkA2ADJANkA2ADJAMoA2QDKANoA2QDKAMsA2gDLANsA2gDLAMwA2wDMANwA2wDMAM0A3ADNAN0A3ADNAM4A3QDOAN4A3QDOAM8A3gDPAN8A3gDPANAA3wDQAOAA3wDQANEA4ADRAOEA4ADRANIA4QDSAOIA4QDSAMMA4gDDANMA4gDTANQA4wDUAOQA4wDUANUA5ADVAOUA5ADVANYA5QDWAOYA5QDWANcA5gDXAOcA5gDXANgA5wDYAOgA5wDYANkA6ADZAOkA6ADZANoA6QDaAOoA6QDaANsA6gDbAOsA6gDbANwA6wDcAOwA6wDcAN0A7ADdAO0A7ADdAN4A7QDeAO4A7QDeAN8A7gDfAO8A7gDfAOAA7wDgAPAA7wDgAOEA8ADhAPEA8ADhAOIA8QDiAPIA8QDiANMA8gDTAOMA8gDjAOQA8wDkAPQA8wDkAOUA9ADlAPUA9ADlAOYA9QDmAPYA9QDmAOcA9gDnAPcA9gDnAOgA9wDoAPgA9wDoAOkA+ADpAPkA+ADpAOoA+QDqAPoA+QDqAOsA+gDrAPsA+gDrAOwA+wDsAPwA+wDsAO0A/ADtAP0A/ADtAO4A/QDuAP4A/QDuAO8A/gDvAP8A/gDvAPAA/wDwAAAB/wDwAPEAAAHxAAEBAAHxAPIAAQHyAAIBAQHyAOMAAgHjAPMAAgHzAPQAAwH0AAQBAwH0APUABAH1AAUBBAH1APYABQH2AAYBBQH2APcABgH3AAcBBgH3APgABwH4AAgBBwH4APkACAH5AAkBCAH5APoACQH6AAoBCQH6APsACgH7AAsBCgH7APwACwH8AAwBCwH8AP0ADAH9AA0BDAH9AP4ADQH+AA4BDQH+AP8ADgH/AA8BDgH/AAABDwEAARABDwEAAQEBEAEBAREBEAEBAQIBEQECARIBEQECAfMAEgHzAAMBEgEDAQQBEwEEARQBEwEEAQUBFAEFARUBFAEFAQYBFQEGARYBFQEGAQcBFgEHARcBFgEHAQgBFwEIARgBFwEIAQkBGAEJARkBGAEJAQoBGQEKARoBGQEKAQsBGgELARsBGgELAQwBGwEMARwBGwEMAQ0BHAENAR0BHAENAQ4BHQEOAR4BHQEOAQ8BHgEPAR8BHgEPARABHwEQASABHwEQAREBIAERASEBIAERARIBIQESASIBIQESAQMBIgEDARMBIgEjASwBJAEsAS0BJAEkAS0BJQEtAS4BJQElAS4BJgEuAS8BJgEmAS8BJwEvATABJwEnATABKAEwATEBKAEoATEBKQExATIBKQEpATIBKgEyATMBKgEqATMBKwEzATQBKwEsATUBLQE1ATYBLQEtATYBLgE2ATcBLgEuATcBLwE3ATgBLwEvATgBMAE4ATkBMAEwATkBMQE5AToBMQExAToBMgE6ATsBMgEyATsBMwE7ATwBMwEzATwBNAE8AT0BNAE1AT4BNgE+AT8BNgE2AT8BNwE/AUABNwE3AUABOAFAAUEBOAE4AUEBOQFBAUIBOQE5AUIBOgFCAUMBOgE6AUMBOwFDAUQBOwE7AUQBPAFEAUUBPAE8AUUBPQFFAUYBPQE+AUcBPwFHAUgBPwE/AUgBQAFIAUkBQAFAAUkBQQFJAUoBQQFBAUoBQgFKAUsBQgFCAUsBQwFLAUwBQwFDAUwBRAFMAU0BRAFEAU0BRQFNAU4BRQFFAU4BRgFOAU8BRgFQAVkBUQFZAVoBUQFRAVoBUgFaAVsBUgFSAVsBUwFbAVwBUwFTAVwBVAFcAV0BVAFUAV0BVQFdAV4BVQFVAV4BVgFeAV8BVgFWAV8BVwFfAWABVwFXAWABWAFgAWEBWAFZAWIBWgFiAWMBWgFaAWMBWwFjAWQBWwFbAWQBXAFkAWUBXAFcAWUBXQFlAWYBXQFdAWYBXgFmAWcBXgFeAWcBXwFnAWgBXwFfAWgBYAFoAWkBYAFgAWkBYQFpAWoBYQFiAWsBYwFrAWwBYwFjAWwBZAFsAW0BZAFkAW0BZQFtAW4BZQFlAW4BZgFuAW8BZgFmAW8BZwFvAXABZwFnAXABaAFwAXEBaAFoAXEBaQFxAXIBaQFpAXIBagFyAXMBagFrAXQBbAF0AXUBbAFsAXUBbQF1AXYBbQFtAXYBbgF2AXcBbgFuAXcBbwF3AXgBbwFvAXgBcAF4AXkBcAFwAXkBcQF5AXoBcQFxAXoBcgF6AXsBcgFyAXsBcwF7AXwBcwF9AYQBfgGEAYUBfgF+AYUBfwGFAYYBfwF/AYYBgAGGAYcBgAGAAYcBgQGHAYgBgQGBAYgBggGIAYkBggGCAYkBgwGJAYoBgwGEAYsBhQGLAYwBhQGFAYwBhgGMAY0BhgGGAY0BhwGNAY4BhwGHAY4BiAGOAY8BiAGIAY8BiQGPAZABiQGJAZABigGQAZEBigGLAZIBjAGSAZMBjAGMAZMBjQGTAZQBjQGNAZQBjgGUAZUBjgGOAZUBjwGVAZYBjwGPAZYBkAGWAZcBkAGQAZcBkQGXAZgBkQGSAZkBkwGZAZoBkwGTAZoBlAGaAZsBlAGUAZsBlQGbAZwBlQGVAZwBlgGcAZ0BlgGWAZ0BlwGdAZ4BlwGXAZ4BmAGeAZ8BmAGZAaABmgGgAaEBmgGaAaEBmwGhAaIBmwGbAaIBnAGiAaMBnAGcAaMBnQGjAaQBnQGdAaQBngGkAaUBngGeAaUBnwGlAaYBnwGgAacBoQGnAagBoQGhAagBogGoAakBogGiAakBowGpAaoBowGjAaoBpAGqAasBpAGkAasBpQGrAawBpQGlAawBpgGsAa0BpgGuAbABrwGuAbEBsAGuAbIBsQGuAbMBsgGuAbQBswGuAbUBtAGuAbYBtQGuAa8BtgGvAbABtwGwAbgBtwGwAbEBuAGxAbkBuAGxAbIBuQGyAboBuQGyAbMBugGzAbsBugGzAbQBuwG0AbwBuwG0AbUBvAG1Ab0BvAG1AbYBvQG2Ab4BvQG2Aa8BvgGvAbcBvgG3AbgBvwG4AcABvwG4AbkBwAG5AcEBwAG5AboBwQG6AcIBwQG6AbsBwgG7AcMBwgG7AbwBwwG8AcQBwwG8Ab0BxAG9AcUBxAG9Ab4BxQG+AcYBxQG+AbcBxgG3Ab8BxgHHAckByAHHAcoByQHLAc0BzAHLAc4BzQHLAc8BzgHLAdABzwHLAdEB0AHLAdIB0QHLAdMB0gHLAcwB0wHMAc0B1AHNAdUB1AHNAc4B1QHOAdYB1QHOAc8B1gHPAdcB1gHPAdAB1wHQAdgB1wHQAdEB2AHRAdkB2AHRAdIB2QHSAdoB2QHSAdMB2gHTAdsB2gHTAcwB2wHMAdQB2wHUAdUB3AHVAd0B3AHVAdYB3QHWAd4B3QHWAdcB3gHXAd8B3gHXAdgB3wHYAeAB3wHYAdkB4AHZAeEB4AHZAdoB4QHaAeIB4QHaAdsB4gHbAeMB4gHbAdQB4wHUAdwB4wHkAeYB5QHkAecB5gHoAeoB6QHoAesB6gHoAewB6wHoAe0B7AHoAe4B7QHoAe8B7gHoAfAB7wHoAekB8AHpAeoB8QHqAfIB8QHqAesB8gHrAfMB8gHrAewB8wHsAfQB8wHsAe0B9AHtAfUB9AHtAe4B9QHuAfYB9QHuAe8B9gHvAfcB9gHvAfAB9wHwAfgB9wHwAekB+AHpAfEB+AHxAfIB+QHyAfoB+QHyAfMB+gHzAfsB+gHzAfQB+wH0AfwB+wH0AfUB/AH1Af0B/AH1AfYB/QH2Af4B/QH2AfcB/gH3Af8B/gH3AfgB/wH4AQAC/wH4AfEBAALxAfkBAAIBAgMCAgIBAgQCAwIFAgcCBgIFAggCBwIFAgkCCAIFAgoCCQIFAgsCCgIFAgwCCwIFAg0CDAIFAgYCDQIGAgcCDgIHAg8CDgIHAggCDwIIAhACDwIIAgkCEAIJAhECEAIJAgoCEQIKAhICEQIKAgsCEgILAhMCEgILAgwCEwIMAhQCEwIMAg0CFAINAhUCFAINAgYCFQIGAg4CFQIOAg8CFgIPAhcCFgIPAhACFwIQAhgCFwIQAhECGAIRAhkCGAIRAhICGQISAhoCGQISAhMCGgITAhsCGgITAhQCGwIUAhwCGwIUAhUCHAIVAh0CHAIVAg4CHQIOAhYCHQIeAiACHwIeAiECIAI='
    ];
    function jointGuard(parent,knee,side){
      const src=atob(suitPlates[knee?1:0]);
      const word=i=>src.charCodeAt(i)|(src.charCodeAt(i+1)<<8);
      const coord=i=>(word(i)<<16>>16)/20000;
      const n=word(0),first=2+11*n;
      const p=new Float32Array(n*3),tint=new Float32Array(n*3);
      const uv=new Float32Array(n*2),faces=new Uint16Array((src.length-first)/2);
      for(let i=0,j=2;i<n;i++,j+=11){
        p[3*i]=coord(j)*side;p[3*i+1]=coord(j+2);p[3*i+2]=coord(j+4);
        for(let k=0;k<3;k++)tint[3*i+k]=src.charCodeAt(j+6+k)/255;
        uv[2*i]=src.charCodeAt(j+9)/255;uv[2*i+1]=src.charCodeAt(j+10)/255;
      }
      for(let i=0,j=first;i<faces.length;i+=3,j+=6){
        faces[i]=word(j);
        faces[i+1]=word(j+(side<0?4:2));faces[i+2]=word(j+(side<0?2:4));
      }
      const g=geometry(new T.BufferGeometry());
      g.setIndex(new T.BufferAttribute(faces,1));
      g.setAttribute('position',new T.BufferAttribute(p,3));
      g.setAttribute('color',new T.BufferAttribute(tint,3));
      g.setAttribute('uv',new T.BufferAttribute(uv,2));
      g.computeVertexNormals();compactSuitNormals(g);
      return mesh(parent,g,guardFinish);
    }

    // A continuous pressure sleeve. One open ring on the forearm matches
    // the end of the upper sleeve. Bend the padded section over the elbow
    // rather than intersecting two cylinders at the hinge.
    function sleeveElbow(part,top,joint){
      const g=part.geometry,attrs=g.attributes,p=attrs.position,n=attrs.normal;
      const jacket=top.geometry.attributes,edge=20*25,sz=part.scale.z;
      const rows=22,stride=25,count=rows*stride;
      for(let i=0;i<stride;i++){
        const j=edge+i;
        p.setXYZ(i,jacket.position.getX(j),jacket.position.getY(j)-joint.position.y,jacket.position.getZ(j));
        n.setXYZ(i,jacket.normal.getX(j),jacket.normal.getY(j),jacket.normal.getZ(j));
      }
      const rest=p.array.slice(0,3*count),normal=n.array.slice(0,3*count);
      const weights=new Float32Array(rows),compression=new Float32Array(count);
      for(let j=0;j<rows;j++){
        const t=j/rows;
        // Nearly uniform angular increments retain room for each inside fold.
        weights[j]=1-t+.61*Math.sin(2*Math.PI*t)/(2*Math.PI);
        for(let i=0;i<stride;i++){
          const a=j*stride+i,z=rest[a*3+2];
          compression[a]=Math.pow(Math.sin(Math.PI*t),1.65)*smoothRamp((-z+.014)/.067);
        }
      }
      p.setUsage(T.DynamicDrawUsage);
      n.setUsage(T.DynamicDrawUsage);
      // Local envelope for the complete bend. Includes the shared upper
      // edge and the folded inner fabric, with room for the offset cuff.
      g.boundingSphere=new T.Sphere(new T.Vector3(0,-.095,0),.212);
      let previous=Infinity;
      return function bendSleeve(){
        const angle=-joint.rotation.x;
        if(angle===previous)return;
        previous=angle;
        const compressionGain=.33*smoothRamp((Math.abs(angle)-.55)/2);
        for(let j=0;j<rows;j++){
          const theta=angle*weights[j],ct=Math.cos(theta),st=Math.sin(theta);
          for(let i=0;i<stride;i++){
            const a=j*stride+i,k=3*a;
            const y=rest[k+1],z=rest[k+2]*sz*(1-compression[a]*compressionGain);
            p.array[k+1]=ct*y-st*z;
            p.array[k+2]=(st*y+ct*z)/sz;
            const ny=normal[k+1],nz=normal[k+2]/sz;
            n.array[k+1]=ct*ny-st*nz;
            n.array[k+2]=(st*ny+ct*nz)*sz;
          }
        }
        p.needsUpdate=n.needsUpdate=true;
      };
    }

    // Shade the existing knee shell at its lower seam as the knee folds.
    // Each shell owns its color buffer so the two legs remain independent.
    function kneeGuardFlex(guardMesh,joint,side){
      if(!guardMesh)return null;
      const geo=guardMesh.geometry;
      const pos=geo.attributes.position;
      const col=geo.attributes.color;
      col.setUsage(T.DynamicDrawUsage);
      const base=new Float32Array(col.array);
      const crease=new Float32Array(pos.count),ridge=new Float32Array(pos.count);
      const delta=new Float32Array(col.array.length);
      const affected=new Uint16Array(pos.count);
      let affectedCount=0;
      for(let i=0;i<pos.count;i++){
        const k=i*3,x=pos.getX(i),y=pos.getY(i),z=pos.getZ(i);
        const edge=.38+.62*clamp((-z+.004)/.12,0,1);
        const azimuth=Math.atan2(z,x);
        const sweep=.012*Math.sin(azimuth+side*.8);
        crease[i]=Math.exp(-Math.pow((y+.069+sweep)/.030,2))*edge;
        ridge[i]=Math.exp(-Math.pow((y+.027+sweep*.6)/.041,2))*edge;
        if(crease[i]+ridge[i]>.012){
          affected[affectedCount++]=i;
          const shade=1+.075*ridge[i]-.17*crease[i];
          delta[k]=base[k]*(shade-1);
          delta[k+1]=base[k+1]*(shade-1);
          delta[k+2]=base[k+2]*(shade-1);
        }
      }
      let previous=-1;
      return function updateKneeGuardFlex(){
        // The kneecap travels between the thigh and shin. Bisect most
        // of the flexion and leave the lower lip close to the shin.
        guardMesh.rotation.x=-.47*joint.rotation.x;
        guardMesh.position.z=.008*smoothRamp((Math.abs(joint.rotation.x)-.12)/.95);
        const gain=smoothRamp((Math.abs(joint.rotation.x)-.055)/.48);
        if(Math.abs(gain-previous)<.009)return;
        previous=gain;
        const c=col.array;
        for(let n=0;n<affectedCount;n++){
          const k=affected[n]*3;
          c[k]=Math.max(0,Math.min(1,base[k]+gain*delta[k]));
          c[k+1]=Math.max(0,Math.min(1,base[k+1]+gain*delta[k+1]));
          c[k+2]=Math.max(0,Math.min(1,base[k+2]+gain*delta[k+2]));
        }
        col.needsUpdate=true;
      };
    }

    function updateLimbClothFlex(){
      for(let i=0;i<legs.length;i++){
        legs[i].clothFlex();
        if(legs[i].guardFlex)legs[i].guardFlex();
      }
      for(let i=0;i<arms.length;i++)arms[i].clothFlex();
    }

    // The ankle solver returns a rotation in shin coordinates. The
    // gaiter and trouser cuff share the same axis above the ankle.
    function flexibleGaiter(boot){
      const g=boot.children[0].geometry;
      const start=g.userData.lipStart, {position:p,normal:n}=g.attributes;
      const p0=p.array.slice(3*start),n0=n.array.slice(start*3);
      const weights=new Float32Array(p.count-start);
      const q=boot.userData.cuffRotation=new T.Quaternion();
      const v=new T.Vector3(),previous=new T.Quaternion(1,0,0,0);
      p.setUsage(T.DynamicDrawUsage);n.setUsage(T.DynamicDrawUsage);
      g.computeBoundingSphere();g.boundingSphere.radius+=.094;
      for(let j=0;j<weights.length;j++)weights[j]=smoothRamp((p0[3*j+1]+.018)/.09);
      return function turnGaiter(target){
        // Keep the tread and heel fixed. Let the gaiter lean over them.
        q.copy(boot.quaternion).invert().multiply(target);
        if(Math.abs(previous.dot(q))>.9999999)return;
        previous.copy(q);
        for(let j=0;j<weights.length;j++){
          const w=weights[j],k=j*3;
          if(!w)continue;
          v.fromArray(p0,k).applyQuaternion(q);
          p.setXYZ(j+start,lerp(p0[k],v.x,w),lerp(p0[k+1],v.y,w),lerp(p0[k+2],v.z,w));
          v.fromArray(n0,k).applyQuaternion(q);
          const inv=1/32767;
          n.setXYZ(j+start,lerp(n0[k],v.x,w)*inv,lerp(n0[k+1],v.y,w)*inv,lerp(n0[k+2],v.z,w)*inv);
        }
        for(const a of [p,n]){
          a.clearUpdateRanges();
          a.addUpdateRange(start*3,weights.length*3);
          a.needsUpdate=true;
        }
      };
    }
    function bindBootCollar(part,boot){
      const g=part.geometry,p=g.attributes.position,n=g.attributes.normal;
      const sx=part.scale.x,sz=part.scale.z;
      const ids=[],weights=[],local=[];
      const turnGaiter=flexibleGaiter(boot),shaft=new T.Quaternion();
      for(let i=0;i<p.count;i++){
        const y=p.getY(i);
        if(y>=-.101)continue;
        const x=p.getX(i)*sx,z=p.getZ(i)*sz;
        const w=smoothRamp((-y-.101)/.149);
        const r=Math.hypot(x,z);
        const limit=.084-.026*smoothRamp((-y-.211)/.056);
        const scale=r>limit?limit/r:1;
        ids.push(i);
        weights.push(w);
        local.push(x*scale,y-boot.userData.restY,z*scale-.003,n.getX(i),n.getY(i),n.getZ(i));
      }
      const q=new T.Quaternion(),t=new T.Vector3(0,1,0),v=new T.Vector3();
      const start=new Float32Array(p.array),dir=new Float32Array(n.array);
      g.boundingSphere.radius+=.085;
      return function fitCollar(){
        if(t.distanceToSquared(boot.position)<.00000001&&Math.abs(q.dot(boot.quaternion))>.9999998)return;
        t.copy(boot.position);q.copy(boot.quaternion);
        shaft.identity().slerp(q,.19);
        turnGaiter(shaft);
        for(let a=0;a<ids.length;a++){
          const i=ids[a],k=3*i,w=weights[a],b=6*a;
          v.fromArray(local,b).applyQuaternion(shaft).add(t);
          p.setXYZ(i,lerp(start[k],v.x/sx,w),lerp(start[k+1],v.y,w),lerp(start[k+2],v.z/sz,w));
          v.fromArray(local,b+3).applyQuaternion(shaft);
          n.setXYZ(i,lerp(dir[k],v.x,w),lerp(dir[k+1],v.y,w),lerp(dir[k+2],v.z,w));
        }
        p.needsUpdate=n.needsUpdate=true;
      };
    }
    // One flexible sleeve connects the two cut edges of each trouser leg.
    // The cylinders have twenty sectors with a duplicate UV seam. Keep
    // both boundary rows coincident with their original parent surfaces.
    const sectorCount=20,rowWidth=sectorCount+1,kneeRows=18;
    const thighEnd=13,shinStart=5;
    function trimJointFaces(g,first,last,keepTop,keepFoot){
      const a=g.index.array,capStart=sectorCount*kneeRows*6;
      const span=[];
      // CylinderGeometry emits strips by angle. Select whole triangles by
      // row index so every sector retains both edges of the longitudinal seam.
      const lo=first*rowWidth,hi=(last+1)*rowWidth;
      for(let j=0;j<capStart;j+=3){
        if(a[j]>=lo&&a[j+1]>=lo&&a[j+2]>=lo&&a[j]<hi&&a[j+1]<hi&&a[j+2]<hi)
          span.push(a[j],a[j+1],a[j+2]);
      }
      if(keepTop)span.push(...a.subarray(capStart,capStart+sectorCount*3));
      if(keepFoot)span.push(...a.subarray(capStart+sectorCount*3));
      g.setIndex(span);
    }
    function trouserKnee(part,thigh,lowerStart,joint,side){
      const g=part.geometry,{position:p,normal:n,color:tint}=g.attributes;
      const top=thigh.geometry.attributes,sz=part.scale.z;
      const bend=new Float32Array((kneeRows+1)*rowWidth);
      const upperOffset=thigh.position.y-joint.position.y;
      const start=thighEnd*rowWidth,end=lowerStart+shinStart*rowWidth;
      for(let row=0;row<=kneeRows;row++){
        const t=row/kneeRows;
        const w=smoothRamp((.99-t)/.98);
        for(let i=0;i<rowWidth;i++){
          const a=start+i,b=end+i,j=row*rowWidth+i;
          const angle=2*Math.PI*(i%sectorCount)/sectorCount;
          const across=Math.sin(angle)*side,back=Math.cos(angle);
          const y=lerp(top.position.getY(a)+upperOffset,p.getY(b),t);
          const crease=.077*drapeFold(y+.021+.029*across+.009*side,.014)
            +.081*drapeFold(y-.047-.023*across-.013*side,.015)
            +.054*drapeFold(y+.068-.015*back,.012);
          const panel=(.68+.32*back)*Math.sin(Math.PI*t);
          const ease=panel*(crease-.058-.023*back);
          const x=lerp(top.position.getX(a),p.getX(b),t)*(1+ease);
          const z=lerp(top.position.getZ(a),p.getZ(b),t)*(1+ease);
          p.setXYZ(j,x,y,z);
          // Eliminate the old bright printed pad under the shaped shell.
          const shade=1+3.8*panel*crease;
          for(let k=0;k<3;k++)tint.array[j*3+k]=Math.round(
            lerp(top.color.array[a*3+k],tint.array[b*3+k],t)*shade);
          bend[j]=w;
        }
      }
      // Compute normals only at construction. Preserve the normals of
      // the two cut edges, including the wrap around the back of the leg.
      const lowerNormals=n.array.slice();
      g.computeVertexNormals();
      n.array.set(lowerNormals.subarray(lowerStart*3),lowerStart*3);
      const edge=new T.Vector3(),opposite=new T.Vector3();
      for(let row=1;row<kneeRows;row++){
        const a=row*rowWidth,b=a+sectorCount;
        edge.fromBufferAttribute(n,a).add(opposite.fromBufferAttribute(n,b)).normalize();
        n.setXYZ(a,edge.x,edge.y,edge.z);n.setXYZ(b,edge.x,edge.y,edge.z);
      }
      for(let i=0;i<rowWidth;i++){
        edge.fromBufferAttribute(top.normal,start+i);
        n.setXYZ(i,edge.x,edge.y,edge.z);
        edge.fromBufferAttribute(n,end+i);
        n.setXYZ(kneeRows*rowWidth+i,edge.x,edge.y,edge.z);
      }
      const pos=p.array.slice(0,bend.length*3),norm=n.array.slice(0,bend.length*3);
      p.setUsage(T.DynamicDrawUsage);n.setUsage(T.DynamicDrawUsage);
      g.computeBoundingSphere();g.boundingSphere.radius+=.046;
      let prior=Infinity;
      return function bendTrouser(){
        const angle=-joint.rotation.x;
        if(prior===angle)return;
        prior=angle;
        const st=Math.sin(angle),ct=Math.cos(angle)-1;
        // Rotate around the knee pin. Compensate for the reduced depth
        // of the fabric mesh so the outer lip follows the thigh exactly.
        for(let j=0;j<kneeRows*rowWidth;j++){
          const k=j*3,w=bend[j];
          const y=pos[k+1],z=pos[k+2]*sz;
          p.array[k+1]=y+w*(ct*y-st*z);
          p.array[k+2]=(z+w*(st*y+ct*z))/sz;
          const ny=norm[k+1],nz=norm[k+2]/sz;
          n.array[k+1]=ny+w*(ct*ny-st*nz);
          n.array[k+2]=(nz+w*(st*ny+ct*nz))*sz;
        }
        p.needsUpdate=n.needsUpdate=true;
      };
    }
    function bindHipSeam(part,root,side){
      const g=part.geometry,p=g.attributes.position;
      const xScale=part.scale.x,zScale=part.scale.z;
      const ids=[],weights=[],base=[],target=new T.Vector3(),prior=new T.Vector3(0,1,0);
      const inv=new T.Quaternion();
      // Include the cap vertices, but leave the pocket and knee in the
      // rigid thigh frame. The rim is tucked inside the waist lining.
      const end=(kneeRows+1)*rowWidth+2*sectorCount+1;
      for(let i=0;i<end;i++){
        const y=p.getY(i)+part.position.y;
        if(y<-.148)continue;
        const blend=smoothRamp(1+y/.148);
        const narrow=1-.52*smoothRamp(1+y/.071);
        ids.push(i);weights.push(blend);
        base.push(p.getX(i)*narrow,p.getY(i),p.getZ(i)*narrow);
      }
      p.setUsage(T.DynamicDrawUsage);
      g.computeBoundingSphere();g.boundingSphere.radius+=.16;
      return function fitHip(){
        inv.copy(root.quaternion).invert();
        target.copy(waistSeal.position);
        target.x+=side*.101;target.y+=.019;
        target.sub(root.position).applyQuaternion(inv);
        // During a squat the end of the leg is already behind the seal.
        // Never turn the fabric back on itself in deep flexion.
        target.y=Math.max(-.008,target.y);
        if(target.distanceToSquared(prior)<1e-9)return;
        prior.copy(target);
        for(let j=0;j<ids.length;j++){
          const k=j*3,w=weights[j];
          p.setXYZ(ids[j],base[k]+w*target.x/xScale,base[k+1]+w*target.y,base[k+2]+w*target.z/zScale);
        }
        p.clearUpdateRanges();
        p.addUpdateRange(0,end*3);
        p.needsUpdate=true;
      };
    }
    function makeLimb(side, leg) {
      const baseY = leg ? hipHeight : .585;
      const baseX = side * (leg ? hipWidth : .252);
      const rootLimb = group(leg ? avatar : torso, baseX, baseY, 0);
      const lengthA = leg ? .398 : .34;
      const lengthB = leg ? .442 : .32;
      const fabricLength = leg ? lengthB - .05 : lengthB;
      const radius = leg ? 0.113 : 0.096;
      const width = leg ? 0.106 : 0.099;
      const shinRadius = leg ? 0.105 : radius;
      const shinWidth = leg ? 0.098 : width;
      // Shallow, asymmetric creases stay close to the elbow or knee as it moves.
      let upperGeometry = leg
        ? pressureSleeveGeometry(radius, lengthA, -1, side * 0.8 + 0.9, width / radius, true)
        : fittedSleeve(true,side);
      dyePressureCloth(upperGeometry);
      if(leg){
        trimJointFaces(upperGeometry,0,thighEnd,true,false);
        upperGeometry = joinIndexed([upperGeometry, thighPocketGeometry(side)]);
      }
      // Mirror the wrap so both pocket flaps stay on the outside.
      if(leg)equipmentUV(upperGeometry,259,320,0,256,side>0);
      else equipmentUV(upperGeometry,130,196);
      compactSuitNormals(upperGeometry);
      const thigh=mesh(rootLimb, upperGeometry, upperCloth, 0, leg ? -lengthA * 0.485 : 0, 0);
      // The upper cuff and stitch runs are in the sleeve weave.
      const joint = group(rootLimb, 0, -lengthA, 0);
      const guardMesh=jointGuard(leg?joint:rootLimb,leg,side);
      let bellows,lowerPart;
      if(leg){
        bellows=pressureSleeveGeometry(radius*.96,.19,1,side*.8+.9,width/radius,false,false,true,false,false,true).translate(0,-.035,0);
        equipmentUV(bellows,328,333+48*shinStart/kneeRows,0,256,side>0);
        const lower=pressureSleeveGeometry(shinRadius,fabricLength,1,side*.8+.9,shinWidth/shinRadius,false,true,false,false).translate(0,-fabricLength*.46,0);
        equipmentUV(lower,333,381,0,256,side>0);
        trimJointFaces(bellows,0,kneeRows,false,false);
        trimJointFaces(lower,shinStart,kneeRows,false,true);
        lowerPart=joinIndexed([bellows,lower]);
      }else lowerPart=fittedSleeve(false,side);
      const lowerMesh=mesh(joint,lowerPart,upperCloth);
      dyePressureCloth(lowerMesh.geometry);
      let handAnchor = null, glove = null;
      let boot = null;
      if (leg) {
        // The gaiter on the shin overlaps the articulated shell.
        const bootRestY = -lengthB + .066;
        boot = group(joint, 0, bootRestY, -0.065);
        // Both soles use the same tread table. Only the two flexible
        // collars need separate position and normal buffers.
        let shoe=overboot;
        if(side>0){
          shoe=geometry(new T.BufferGeometry());
          shoe.setIndex(overboot.index);
          for(const [k,a] of Object.entries(overboot.attributes)){
            shoe.setAttribute(k,(k==='position'||k==='normal')?a.clone():a);
          }
          shoe.userData=overboot.userData;
        }
        mesh(boot,shoe,bootCloth);
        boot.userData.restY = bootRestY;
      } else {
        // The soft pressure cuff and tailored glove share the unchanged grip anchor.
        handAnchor = group(joint, 0, -lengthB - 0.035, -0.035);
        handAnchor.scale.setScalar(1/trunkScale);
        glove=mesh(handAnchor,pressureGloveGeometry(side),gloveMat);
      }
      for(const segment of [rootLimb,joint]){
        for(const piece of segment.children){
          if(!piece.isMesh) continue;
          piece.scale.x*=leg?.875:.87;
          piece.scale.z*=leg?.868:.862;
        }
      }
      const clothFlex=leg?trouserKnee(lowerMesh,thigh,bellows.attributes.position.count,joint,side):
        sleeveElbow(lowerMesh,thigh,joint);
      const fitCollar=leg?bindBootCollar(lowerMesh,boot):null;
      const fitHip=leg?bindHipSeam(thigh,rootLimb,side):null;
      const guardFlex=leg?kneeGuardFlex(guardMesh,joint,side):null;
      return { root: rootLimb, joint: joint, side: side, leg: leg, hand: handAnchor, glove, boot: boot, fitCollar, fitHip, clothFlex, guardFlex };
    }
    if(split)yield;
    const legs = [makeLimb(-1, true), makeLimb(1, true)];
    if(split)yield;
    const arms = [makeLimb(-1, false), makeLimb(1, false)];
    if(split)yield;
    const leftArm = arms[0];
    const rightArm = arms[1];
    const shoulderRest=rightArm.root.position.clone();
    const sunlineHardware = body === 301 && options.sunline ? makeSunlineHardware() : null;
    const handleReach = .32;
    const drawSeconds = .78;
    const rightReachGripLocal = new T.Vector3(.275, 0, 0);
    const reachGripWorld = new T.Vector3();
    const reachHandWorld = new T.Vector3();
    const reachGoal = new T.Vector3();
    const reachDelta = new T.Vector3();
    const reachFrom = new T.Vector3();
    const reachDirection = new T.Vector3();
    const reachAlign = new T.Quaternion();
    const reachTorsoInverse = new T.Matrix4();

    function makeSunlineHardware() {
      const relayX=-3, relayZ=-3.5, relayY=floorAt(relayX,relayZ);
      const relay=group(scene,relayX,relayY,relayZ);
      relay.visible=false;
      const dark=material(new T.MeshStandardMaterial({color:0x172126,roughness:.5,metalness:.23}));
      const steel=material(new T.MeshStandardMaterial({color:0x9ba9aa,roughness:.38,metalness:.62}));
      const shell=material(new T.MeshStandardMaterial({color:0xb6bcc0,roughness:.53,metalness:.3}));
      const face=material(new T.MeshStandardMaterial({color:0x101a20,roughness:.36,metalness:.22}));
      const cableMat=material(new T.MeshStandardMaterial({color:0x252c2e,roughness:.64,metalness:.12}));
      const glow=material(new T.MeshStandardMaterial({color:0xe7a34c,emissive:0x9c4c18,emissiveIntensity:.28,roughness:.3}));
      const green=material(new T.MeshStandardMaterial({color:0x7ee7b6,emissive:0x267c58,emissiveIntensity:.3,roughness:.3}));
      const portX=.14, portY=1.116, portZ=.08;
      const portPad=mesh(relay,boxGeo,shell,portX,portY+.009,portZ);
      portPad.scale.set(.084,.016,.084);
      const portFace=mesh(relay,cylGeo,face,portX,portY+.020,portZ);
      portFace.scale.set(.036,.004,.036);
      const portRing=mesh(relay,geometry(new T.TorusGeometry(.028,.005,6,18)),steel,portX,portY+.024,portZ);
      portRing.rotation.x=-Math.PI/2;
      const portPlug=mesh(relay,cylGeo,steel,portX,portY+.044,portZ);
      portPlug.scale.set(.011,.040,.011);
      const socket=group(relay,portX,portY+.067,portZ);

      const controller=group(rightArm.hand,0,-.05,0);
      controller.scale.z=-1;
      controller.visible=false;
      const casework=mesh(controller,boxGeo,shell,0,-.047,-.007);
      casework.scale.set(.108,.139,.052);
      const frontPanel=mesh(controller,boxGeo,face,0,-.047,.020);
      frontPanel.scale.set(.078,.104,.007);
      const bezel=mesh(controller,boxGeo,steel,0,-.047,.025);
      bezel.scale.set(.083,.109,.004);
      const screen=mesh(controller,boxGeo,face,0,-.047,.028);
      screen.scale.set(.073,.099,.004);
      const leverPivot=group(controller,.043,-.020,.033);
      const leverSeat=mesh(leverPivot,lowSphereGeo,dark,0,0,0);
      leverSeat.scale.setScalar(.018);
      const leverStem=mesh(leverPivot,cylGeo,steel,0,-.026,0);
      leverStem.scale.set(.007,.052,.007);
      const leverTip=mesh(leverPivot,lowSphereGeo,glow,0,-.054,0);
      leverTip.scale.setScalar(.012);
      const lamp=mesh(controller,sphereGeo,glow,-.025,-.008,.034);
      lamp.scale.setScalar(.012);
      const tickA=mesh(controller,boxGeo,steel,-.026,-.035,.034);
      tickA.scale.set(.0025,.022,.002);
      const tickB=mesh(controller,boxGeo,steel,-.026,-.062,.034);
      tickB.scale.set(.0025,.022,.002);
      const cableBoot=mesh(controller,cylGeo,dark,.064,-.079,-.006);
      cableBoot.rotation.z=Math.PI/2;
      cableBoot.scale.set(.009,.040,.009);
      const toolSocket=group(controller,.084,-.079,-.006);

      const stations=mobile?18:26, radial=6, stationXYZ=new Float32Array(stations*3);
      const cableGeometry=geometry(new T.BufferGeometry());
      const cablePositions=new Float32Array(stations*radial*3);
      const cableNormals=new Float32Array(stations*radial*3);
      const cableIndices=new Uint16Array((stations-1)*radial*6);
      let index=0;
      for(let i=0;i<stations-1;i++){
        for(let j=0;j<radial;j++){
          const a=i*radial+j,b=i*radial+(j+1)%radial,c=(i+1)*radial+j,d=(i+1)*radial+(j+1)%radial;
          cableIndices[index++]=a;cableIndices[index++]=c;cableIndices[index++]=b;
          cableIndices[index++]=b;cableIndices[index++]=c;cableIndices[index++]=d;
        }
      }
      const cablePositionAttribute=new T.BufferAttribute(cablePositions,3).setUsage(T.DynamicDrawUsage);
      const cableNormalAttribute=new T.BufferAttribute(cableNormals,3).setUsage(T.DynamicDrawUsage);
      cableGeometry.setAttribute('position',cablePositionAttribute);
      cableGeometry.setAttribute('normal',cableNormalAttribute);
      cableGeometry.setIndex(new T.BufferAttribute(cableIndices,1));
      const cable=mesh(scene,cableGeometry,cableMat);
      cable.visible=false;
      cable.frustumCulled=false;
      const socketWorld=new T.Vector3(), toolWorld=new T.Vector3(), handWorld=new T.Vector3();
      const centre=new T.Vector3(), tangent=new T.Vector3(), side=new T.Vector3(), normal=new T.Vector3();
      const worldUp=new T.Vector3(0,1,0);
      const fromShoulder=new T.Vector3(), reachFrom=new T.Vector3(), reachDirection=new T.Vector3(), reachOutside=new T.Vector3();
      const reachAlign=new T.Quaternion(), reachTarget=new T.Quaternion();
      const targetLocal=new T.Vector3(.27,.358,-.49);
      let blend=0, previousDegrees=NaN, previousGreen=false;
      const diagnosticEnabled=typeof window!=='undefined' && new URLSearchParams(window.location.search).has('diagnostics');
      const diagnostic=diagnosticEnabled?{socket:[0,0,0],hand:[0,0,0],tool:[0,0,0],angle:0,blend:0,aligned:false}:null;
      if(diagnostic)root.sunlineContact=diagnostic;

      function updateCable(){
        socket.getWorldPosition(socketWorld);
        toolSocket.getWorldPosition(toolWorld);
        const dx=toolWorld.x-socketWorld.x,dy=toolWorld.y-socketWorld.y,dz=toolWorld.z-socketWorld.z;
        const distance=Math.hypot(dx,dy,dz), sag=Math.min(.51,.08+.16*distance);
        for(let i=0;i<stations;i++){
          const t=i/(stations-1), offset=i*3;
          const x=socketWorld.x+dx*t+.13*Math.sin(t*Math.PI),z=socketWorld.z+dz*t;
          // Feed the lead up through the socket, then over the lip of the housing.
          const edge=Math.max(Math.abs(x-relayX)-.23,Math.abs(z-relayZ)-.19);
          const lead=clamp(.19/Math.max(.35,distance),.13,.36);
          const u=clamp((t-lead)/(1-lead),0,1), arc=smoothRamp(u);
          const drop=16*u*u*(1-u)*(1-u)*sag;
          const supported=socketWorld.y+.043*Math.sin(Math.min(1,t/lead)*Math.PI);
          const clear=supported-.035-Math.max(0,edge)*2.3;
          const y=i===stations-1?toolWorld.y:Math.max(supported+dy*arc-drop,floorAt(x,z)+.025,clear);
          stationXYZ[offset]=x;stationXYZ[offset+1]=y;stationXYZ[offset+2]=z;
        }
        for(let i=0;i<stations;i++){
          const previous=Math.max(0,i-1)*3,next=Math.min(stations-1,i+1)*3,at=i*3;
          tangent.set(stationXYZ[next]-stationXYZ[previous],stationXYZ[next+1]-stationXYZ[previous+1],stationXYZ[next+2]-stationXYZ[previous+2]).normalize();
          side.crossVectors(tangent,worldUp);
          if(side.lengthSq()<1e-7)side.set(1,0,0);else side.normalize();
          normal.crossVectors(side,tangent).normalize();
          centre.set(stationXYZ[at],stationXYZ[at+1],stationXYZ[at+2]);
          for(let j=0;j<radial;j++){
            const angle=j*Math.PI*2/radial,c=Math.cos(angle),s=Math.sin(angle),v=(i*radial+j)*3;
            const nx=side.x*c+normal.x*s,ny=side.y*c+normal.y*s,nz=side.z*c+normal.z*s;
            cablePositions[v]=centre.x+nx*.009;cablePositions[v+1]=centre.y+ny*.009;cablePositions[v+2]=centre.z+nz*.009;
            cableNormals[v]=nx;cableNormals[v+1]=ny;cableNormals[v+2]=nz;
          }
        }
        cablePositionAttribute.needsUpdate=true;cableNormalAttribute.needsUpdate=true;
      }

      function update(dt,active,degrees,aligned){
        const rate=1-Math.exp(-Math.max(0,dt)*(active?12:8));
        blend=active?blend+(1-blend)*rate:blend*(1-rate);
        if(blend<.001)blend=0;
        const shown=blend>0;
        controller.visible=shown;cable.visible=shown;relay.visible=shown;
        if(!shown)return blend;
        const safeDegrees=Number.isFinite(degrees)?Math.max(-60,Math.min(60,degrees)):0;
        leverPivot.rotation.z=-safeDegrees*Math.PI/180*.62;
        const greenNow=!!active && !!aligned;
        if(previousDegrees!==safeDegrees || previousGreen!==greenNow){
          const lampMaterial=greenNow?green:glow;
          lamp.material=lampMaterial;leverTip.material=lampMaterial;
          previousDegrees=safeDegrees;previousGreen=greenNow;
        }
        if(diagnostic)diagnostic.aligned=greenNow;
        glow.emissiveIntensity=.22+.55*Math.abs(safeDegrees)/60;
        green.emissiveIntensity=.24+.52*Math.abs(safeDegrees)/60;
        return blend;
      }
      function draw(degrees,hand){
        if(blend<=0){if(diagnostic)diagnostic.blend=0;return;}
        if(diagnostic)hand.getWorldPosition(handWorld);
        updateCable();
        if(diagnostic){
          diagnostic.socket[0]=socketWorld.x;diagnostic.socket[1]=socketWorld.y;diagnostic.socket[2]=socketWorld.z;
          diagnostic.hand[0]=handWorld.x;diagnostic.hand[1]=handWorld.y;diagnostic.hand[2]=handWorld.z;
          diagnostic.tool[0]=toolWorld.x;diagnostic.tool[1]=toolWorld.y;diagnostic.tool[2]=toolWorld.z;
          diagnostic.angle=Number.isFinite(degrees)?degrees:0;diagnostic.blend=blend;
        }
      }
      function dispose(){
        if(controller.parent)controller.parent.remove(controller);
        if(cable.parent)cable.parent.remove(cable);
        if(relay.parent)relay.parent.remove(relay);
        if(diagnostic && root.sunlineContact===diagnostic)delete root.sunlineContact;
      }
      return {update,draw,dispose,get blend(){return blend},targetLocal,reachFrom,reachDirection,reachOutside,reachAlign,reachTarget,fromShoulder};
    }

    function updateSunlineArm(dt) {
      if(!sunlineHardware)return;
      const isTuning=sunline?.tuning()===true;
      const rawDegrees=isTuning?sunline.degrees():0;
      const aligned=isTuning&&sunline.aligned();
      const blend=sunlineHardware.update(dt,isTuning,rawDegrees,aligned);
      if(blend<=0){sunlineHardware.draw(rawDegrees,rightArm.hand);return;}
      rightArm.root.position.copy(shoulderRest);
      sunlineHardware.fromShoulder.copy(sunlineHardware.targetLocal).sub(rightArm.root.position);
      const upper=.34,handY=.355,handZ=.035,lower=Math.hypot(handY,handZ);
      const handAngle=Math.atan2(handZ,handY);
      const minReach=Math.abs(upper-lower)+.001,maxReach=upper+lower-.001;
      let rawDistance=sunlineHardware.fromShoulder.length();
      if(rawDistance<1e-6)return;
      const distance=Math.max(minReach,Math.min(maxReach,rawDistance));
      sunlineHardware.fromShoulder.multiplyScalar(distance/rawDistance);
      const cosElbow=Math.max(-1,Math.min(1,(distance*distance-upper*upper-lower*lower)/(2*upper*lower)));
      const elbowX=Math.acos(cosElbow)-handAngle;
      const innerY=-upper-handY*Math.cos(elbowX)+handZ*Math.sin(elbowX);
      const innerZ=-handY*Math.sin(elbowX)-handZ*Math.cos(elbowX);
      sunlineHardware.reachFrom.set(0,innerY,innerZ).applyQuaternion(rightArm.root.quaternion).normalize();
      sunlineHardware.reachDirection.copy(sunlineHardware.fromShoulder).normalize();
      sunlineHardware.reachAlign.setFromUnitVectors(sunlineHardware.reachFrom,sunlineHardware.reachDirection);
      sunlineHardware.reachTarget.copy(rightArm.root.quaternion).premultiply(sunlineHardware.reachAlign);
      const axis=sunlineHardware.reachDirection;
      sunlineHardware.reachFrom.set(0,-1,0).applyQuaternion(sunlineHardware.reachTarget);
      sunlineHardware.reachFrom.addScaledVector(axis,-sunlineHardware.reachFrom.dot(axis)).normalize();
      sunlineHardware.reachOutside.set(.34,-1,0);
      sunlineHardware.reachOutside.addScaledVector(axis,-sunlineHardware.reachOutside.dot(axis)).normalize();
      const swivelCross=sunlineHardware.fromShoulder.crossVectors(sunlineHardware.reachFrom,sunlineHardware.reachOutside);
      const swivel=Math.atan2(swivelCross.dot(axis),sunlineHardware.reachFrom.dot(sunlineHardware.reachOutside));
      sunlineHardware.reachAlign.setFromAxisAngle(axis,swivel);
      sunlineHardware.reachTarget.premultiply(sunlineHardware.reachAlign);
      rightArm.root.quaternion.slerp(sunlineHardware.reachTarget,blend);
      rightArm.joint.rotation.x=lerp(rightArm.joint.rotation.x,elbowX,blend);
      avatar.updateMatrixWorld(true);
      sunlineHardware.draw(rawDegrees,rightArm.hand);
    }

    // A two-hand EVA rotary hammer has a balanced cross-grip and a protected drive body.
    const drillAssembly = group(scene);
    const toolSteel = material(new T.MeshStandardMaterial({color:0xaeb9bb,roughness:.39,metalness:.38}));
    // Keep the motor and both end caps inside a 152 mm diameter so the
    // pressure sleeves clear them on the way back to the rack.
    function sleeve(parent, y, radius, depth, finish) {
      const part=mesh(parent,cylGeo,finish,0,y,0);
      part.scale.set(radius*2,depth,radius*2);
      return part;
    }
    mesh(drillAssembly,equipmentUV(cylGeo.clone(),200,254,129,255),helmetCoat,0,.128,0).scale.set(.152,.26,.152);
    // One indexed profile per moving part. The motor rings used to need
    // four separate cylinder draws. Keep the collars inside the glove
    // clearance envelope, including while the tool slides into the rack.
    function driveProfile(rows){
      const positions=[],colours=[],indices=[],n=10;
      const tint=new T.Color();
      for(let i=0;i<rows.length;i++){
        const [y,r,finish]=rows[i];
        tint.setHex(finish);
        for(let j=0;j<n;j++){
          const theta=j*Math.PI*2/n;
          positions.push(r*Math.cos(theta),y,r*Math.sin(theta));
          colours.push(tint.r,tint.g,tint.b);
          if(!i)continue;
          const a=i*n+j,b=i*n+(j+1)%n;
          indices.push(a-n,a,b,b,b-n,a-n);
        }
      }
      const g=new T.BufferGeometry();
      g.setAttribute('position',new T.Float32BufferAttribute(positions,3));
      g.setAttribute('color',new T.Float32BufferAttribute(colours,3));
      g.setIndex(indices);
      g.computeVertexNormals();
      compactSuitArrays(g);
      return mesh(drillAssembly,g,driveMetal);
    }
    const darkDrive=0x3a4648,steelDrive=0x858f8d,trimDrive=0xa85b32,boreDrive=0x172125;
    // The housing print remains visible between the two lock rings.
    driveProfile([
      [.012,.068,boreDrive],[.014,.075,darkDrive],[.048,.075,darkDrive],[.054,.062,boreDrive],
      [.213,.062,boreDrive],[.216,.075,darkDrive],[.244,.075,darkDrive],[.251,.069,boreDrive],
      [.254,.069,steelDrive],[.286,.069,steelDrive],[.290,.068,trimDrive],[.304,.068,trimDrive],
      [.313,.065,boreDrive],[.313,.053,boreDrive],[.322,.053,darkDrive],[.363,.053,darkDrive],
      [.377,.045,steelDrive],[.380,.039,boreDrive],[.380,.025,boreDrive]
    ]);
    // Three nested sections, with a high-visibility band on the outer
    // guide and dark seals at each reduction in bore. Local Y is the
    // fraction of the exposed length from the motor to the bit.
    const drillBody=driveProfile([
      [-.5,.047,boreDrive],[-.47,.047,darkDrive],[-.455,.047,trimDrive],[-.440,.047,trimDrive],
      [-.38,.047,darkDrive],[-.37,.047,steelDrive],[-.20,.047,steelDrive],[-.195,.050,darkDrive],
      [-.168,.050,darkDrive],[-.163,.041,boreDrive],[-.155,.041,steelDrive],[.096,.041,steelDrive],
      [.101,.045,darkDrive],[.129,.045,darkDrive],[.133,.034,boreDrive],[.144,.034,steelDrive],
      [.482,.034,steelDrive],[.50,.030,boreDrive],[.50,0,boreDrive]
    ]);
    // The chuck slides during percussion, independently of bit rotation.
    const drillFeedSleeve=driveProfile([
      [-.5,.034,boreDrive],[-.49,.054,darkDrive],[-.42,.057,darkDrive],[-.30,.057,steelDrive],
      [-.27,.057,boreDrive],[.19,.057,darkDrive],[.22,.057,trimDrive],[.25,.057,trimDrive],
      [.38,.057,darkDrive],[.45,.052,darkDrive],[.5,.034,boreDrive]
    ]);
    const drillTip=group(drillAssembly);
    sleeve(drillTip,-.20,.046,.035,palette.copper);
    const turns=[];
    for(let i=0;i<=46;i++){
      const phase=i*6*Math.PI/46;
      turns.push(new T.Vector3(.042*Math.cos(phase),-.215+i*.0047,.042*Math.sin(phase)));
    }
    mesh(drillTip,new T.TubeGeometry(new T.CatmullRomCurve3(turns),46,.012,5,false),toolSteel);
    const drillCrossGrip = group(drillAssembly);
    // One turned handle profile keeps the palms on a narrow rubber grip and
    // carries both warm-metal end caps as part of the same continuous mesh.
    function makeCrossGrip() {
      // Radius in metres. Keep the constant section under each glove
      // clear of the ferrule and the rounded lip of the stop.
      const half = [[.094,.021,0],[.099,.023,1],[.102,.024,2],[.119,.024,2],
        [.122,.0235,1],[.127,.024,3],[.409,.024,3],[.412,.024,1],
        [.415,.024,2],[.431,.024,2],[.434,.023,1],[.435,.020,0]];
      const rings = half.slice().reverse().map(([x,r,t]) => [-x,r,t]).concat(half);
      const n = 12, points = [], tint = [], faces = [], uv = [];
      const finishes = [0x657176,0x293234,0xb87344,0x161c1e].map(value => new T.Color(value));
      for (let i=0; i<rings.length; i++) {
        const [x,r,t] = rings[i], c = finishes[t];
        for (let j=0; j<n; j++) {
          const a = j*2*Math.PI/n;
          points.push(x, r*Math.cos(a), r*Math.sin(a));
          // Align the pressed bands with the sleeve ends. The ferrules
          // sample an unstitched part of the same texture.
          const pad=t===3;
          const along = Math.abs(x)<.27 ? .06 : .95;
          uv.push(.095 + .07*Math.sin(a), pad ? along : .53+.3*r*Math.cos(a));
          const ridge = pad ? (j%2 ? 1.14 : .92) : 1.08;
          tint.push(c.r*ridge, c.g*ridge, c.b*ridge);
          if (i) {
            const b = i*n+j, d = i*n+(j+1)%n;
            faces.push(b-n,d,b, b-n,d-n,d);
          }
        }
      }
      for (const i of [0,rings.length-1]) {
        const end = points.length/3, c = finishes[1];
        points.push(rings[i][0],0,0);
        uv.push(.095,.53);
        tint.push(c.r,c.g,c.b);
        for (let j=0;j<n;j++) {
          const b=i*n+j, d=i*n+(j+1)%n;
          faces.push(end, i?b:d, i?d:b);
        }
      }
      const g = new T.BufferGeometry();
      g.setAttribute('position', new T.Float32BufferAttribute(points,3));
      g.setAttribute('color', new T.Float32BufferAttribute(tint,3));
      g.setAttribute('uv', new T.Float32BufferAttribute(uv,2));
      g.setIndex(faces);
      g.computeVertexNormals();
      return g;
    }
    const drillHandle = mesh(drillCrossGrip, makeCrossGrip(), material(new T.MeshStandardMaterial({
      vertexColors:true, roughness:.82, metalness:.04
    })));
    // The telescopic handle slides through the open channel in each
    // glove. The carry side locks before the motor leaves the rack.
    // Keep the shoulders of the stops flush with the rubber surface.
    function extendHandle(t,span,offset){
      if(t===1){
        drillHandle.scale.x=1;
        drillHandle.position.x=0;
        return;
      }
      const right=smoothRamp((t-.235)/.085);
      const left=smoothRamp((t-.70)/.27);
      const out=lerp(.061,(.435*span+offset),right);
      const inner=lerp(-.061,(-.435*span+offset),left);
      drillHandle.scale.x=(out-inner)/(.87*span);
      drillHandle.position.x=(.5*(out+inner)-offset)/span;
    }
    // Two open saddles on a single rail. The drive swings out towards
    // +X. Leave that side open all the way from the pack to the sleeve.
    const rackX=.291,rackZ=.288;
    const drillStowAnchor=group(torso,rackX,.596,rackZ);
    drillStowAnchor.rotation.x=Math.PI;
    {
      const vertices=[],indices=[],tints=[],shade=new T.Color();
      function block(x,y,z,w,h,d,finish,angle=0){
        const start=vertices.length/3,c=Math.cos(angle),s=Math.sin(angle);
        shade.setHex(finish);
        // Share the eight corners. The long edge of each saddle is
        // only a few pixels across in the walking camera.
        for(let i=0;i<8;i++){
          const u=i&1?w*.5:-w*.5,v=i&4?d*.5:-d*.5;
          vertices.push(x+c*u+s*v,y+(i&2?h*.5:-h*.5),z-s*u+c*v);
          tints.push(shade.r,shade.g,shade.b);
        }
        for(const k of [0,2,1,1,2,3,4,5,6,6,5,7,0,1,4,4,1,5,
          2,6,3,3,6,7,0,4,2,2,4,6,1,3,5,5,3,7])indices.push(start+k);
      }
      // Foot, channel and wear strip, built in pack coordinates.
      block(.136,.345,.257,.022,.44,.035,darkDrive);
      block(.108,.345,.286,.014,.42,.020,steelDrive);
      block(.164,.345,.286,.014,.42,.020,steelDrive);
      for(const y of [.323,.547]){
        block(.162,y,rackZ,.082,.055,.078,darkDrive);
        block(.168,y,rackZ+.040,.055,.028,.009,trimDrive);
        // A close spring hoop holds the 152 mm motor with a small clearance.
        const radius=.075/trunkScale+.010;
        for(let k=-1;k<=1;k++){
          const a=.30*k;
          block(rackX-radius*Math.cos(a),y,rackZ+radius*Math.sin(a),
            .020,.036,.034,k===0?boreDrive:darkDrive,a);
        }
      }
      const cradle=geometry(new T.BufferGeometry());
      cradle.setAttribute('position',new T.Float32BufferAttribute(vertices,3));
      cradle.setAttribute('color',new T.Float32BufferAttribute(tints,3));
      cradle.setIndex(indices);
      cradle.computeVertexNormals();
      compactSuitArrays(cradle);
      mesh(torso,cradle,driveMetal).name='drill-cradle';
    }
    const drillTetherSocket=group(torso,.162,.395,.337);
    // One retracting umbilical. Use a shared set of rings, including
    // dark strain relief and two reflective identification bands.
    const hoseRings=25, hoseSides=6;
    const lineGeo=geometry(new T.BufferGeometry());
    const linePoints=new T.BufferAttribute(new Float32Array(hoseRings*hoseSides*3),3);
    const lineNormals=new T.BufferAttribute(new Float32Array(linePoints.array.length),3);
    linePoints.setUsage(T.DynamicDrawUsage);
    lineNormals.setUsage(T.DynamicDrawUsage);
    const lineColors=[], lineFaces=[], section=[];
    for(let j=0;j<hoseSides;j++){
      const angle=j*Math.PI*2/hoseSides;
      section.push([Math.cos(angle),Math.sin(angle)]);
    }
    for(let i=0;i<hoseRings;i++){
      const end=Math.min(i,hoseRings-1-i);
      // Graphite outer braid, strain relief, and short orange markings.
      const tint=end<2?0x293536:end===2?0x948574:end===3?0x202526:
        end===4||end===5?0xce6c35:end===6?0xb9a785:0x353a39;
      const c=new T.Color(tint);
      for(let j=0;j<hoseSides;j++){
        lineColors.push(c.r,c.g,c.b);
        if(!i)continue;
        const a=(i-1)*hoseSides+j,b=(i-1)*hoseSides+(j+1)%hoseSides;
        lineFaces.push(a,b,a+hoseSides,b,b+hoseSides,a+hoseSides);
      }
    }
    lineGeo.setAttribute('position',linePoints);
    lineGeo.setAttribute('normal',lineNormals);
    lineGeo.setAttribute('color',new T.Float32BufferAttribute(lineColors,3));
    lineGeo.setIndex(lineFaces);
    const drillLine=mesh(scene,lineGeo,material(new T.MeshStandardMaterial({vertexColors:true,roughness:.69})));
    drillLine.visible=drillLine.frustumCulled=false;
    // A single draw per frame for the fragments kicked up at the drill face.
    const sparks = Array.from({length:13},()=>({mesh:new T.Object3D(),life:0,size:0,vx:0,vy:0,vz:0,
      spinX:0,spinY:0,spinZ:0,grounded:false,floorY:0}));
    // Small, chipped clasts use the same single instanced draw on every world.
    // A coordinate-based deformation keeps shared vertices aligned.
    const finesGeo=geometry(new T.IcosahedronGeometry(1,0));
    const finesPosition=finesGeo.attributes.position;
    const finesColor=new Float32Array(finesPosition.count*3);
    for(let i=0;i<finesPosition.count;i++){
      const x=finesPosition.getX(i),y=finesPosition.getY(i),z=finesPosition.getZ(i);
      const shape=.88+.10*Math.sin(19.7*x-13.1*y+27.3*z);
      finesPosition.setXYZ(i,
        x*shape*(.84+.10*Math.sin(11*y+7*z)),
        y*shape*(.58+.10*Math.sin(9*z-5*x)),
        z*shape*(.96+.12*Math.sin(8*x+6*y)));
      const shade=.84+.20*(.5+.5*Math.sin(31*x-17*y+23*z));
      finesColor[i*3]=shade;
      finesColor[i*3+1]=shade*(.96+.04*Math.sin(7*x+9*z));
      finesColor[i*3+2]=shade*(.91+.07*Math.sin(5*y-8*z));
    }
    finesPosition.needsUpdate=true;
    finesGeo.setAttribute('color',new T.BufferAttribute(finesColor,3));
    finesGeo.computeVertexNormals();
    finesGeo.computeBoundingSphere();
    const finesBase=icy?0xc1d2d2:coreWorld?coreVisual.shades[0]:remote?0x7e766d:isCinder?0xc17a4e:0xb45b3d;
    const finesMat=material(new T.MeshStandardMaterial({color:finesBase,vertexColors:true,roughness:.97,metalness:0,flatShading:true}));
    const fragments=new T.InstancedMesh(finesGeo,finesMat,sparks.length);
    fragments.frustumCulled=false;
    scene.add(fragments);
    // Batch rigid siblings without freezing animated joints, tools or cargo.
    function batchRigidParts(node) {
      const sets = new Map();
      for(const child of node.children.slice()){
        if(child.children.length) batchRigidParts(child);
        if(!child.isMesh || child.isInstancedMesh || child.children.length || child.material.transparent ||
           !child.visible || cargoSlots.some(pair=>pair.includes(child))) continue;
        const key=child.geometry.id+'/'+child.material.id;
        if(!sets.has(key)) sets.set(key,[]);
        sets.get(key).push(child);
      }
      for(const items of sets.values()){
        if(items.length<2) continue;
        const first=items[0],batch=new T.InstancedMesh(first.geometry,first.material,items.length);
        items.forEach((part,i)=>{part.updateMatrix();batch.setMatrixAt(i,part.matrix);node.remove(part)});
        node.add(batch);
      }
    }
    if(split)yield;
    batchRigidParts(avatar);
    batchRigidParts(ship);
    // Shade the fabric from the same sun as the shadows on the soil. Project
    // the articulated volumes once per pose. Each cloth draw uses the
    // nearest point on the projected segment, without a shadow map.
    const sunRight=new T.Vector3(solar.z,0,-solar.x).normalize();
    const sunUp=new T.Vector3().crossVectors(solar,sunRight);
    const sunFrame=new T.Matrix3().set(
      sunRight.x,sunRight.y,sunRight.z, sunUp.x,sunUp.y,sunUp.z, solar.x,solar.y,solar.z);
    const suitVolumes=new Float32Array(9*8);
    const shadeA=new T.Vector3(),shadeB=new T.Vector3();
    function suitVolume(i,node,top,bottom,z,radius){
      const a=shadeA.set(0,top,z).applyMatrix4(node.matrixWorld).applyMatrix3(sunFrame);
      const d=shadeB.set(0,bottom,z).applyMatrix4(node.matrixWorld).applyMatrix3(sunFrame).sub(a);
      const k=i*8;
      a.toArray(suitVolumes,k);
      suitVolumes[k+3]=radius;
      d.toArray(suitVolumes,k+4);
      suitVolumes[k+7]=1/Math.max(.0001,d.x*d.x+d.y*d.y);
    }
    function shadeSuit(){
      pressureLine();
      suitVolume(0,helmet,1.055,1.055,-.025,.158);
      suitVolume(1,jacket,.515,.125,0,.161);
      suitVolume(2,jacket,.54,.22,.26,.109);
      for(let i=0;i<2;i++){
        suitVolume(3+i,arms[i].root,-.015,-.31,0,.076);
        suitVolume(5+i,arms[i].joint,-.01,-.29,0,.068);
        suitVolume(7+i,legs[i].root,-.045,-.37,0,.094);
      }
    }
    function suitSun(shader){
      // A small two-direction twill spans the dark textile panels. Fade
      // the yarn before it gets narrower than a pixel to avoid flicker.
      if(!mobile)shader.fragmentShader=shader.fragmentShader.replace('#include <color_fragment>',`
        #include <color_fragment>
        vec2 clothUV=vMapUv*vec2(181.,264.);
        vec2 textileWidth=fwidth(clothUV);
        float clothScale=1.-smoothstep(.23,1.5,max(textileWidth.x,textileWidth.y));
        float textile=1.-smoothstep(.10,.32,max(diffuseColor.r,diffuseColor.g));
        vec2 warp=abs(fract(clothUV)-.5)*2.;
        float ridge=mix(warp.x,warp.y,step(.5,fract(dot(floor(clothUV),vec2(.25,.75)))));
        float nap=fract(.1031*floor(clothUV.x)+.2937*floor(clothUV.y));
        diffuseColor.rgb*=1.+clothScale*textile*((ridge-.5)*.19+(nap-.5)*.15);
      `);
      shader.uniforms.sunFrame={value:sunFrame};
      shader.uniforms.suitVolumes={value:suitVolumes};
      shader.vertexShader='uniform mat3 sunFrame; varying vec3 suitLightPoint;\n'+shader.vertexShader.replace(
        '#include <project_vertex>',`
        #include <project_vertex>
        suitLightPoint=sunFrame*(cameraPosition+mvPosition.xyz*mat3(viewMatrix));`);
      shader.fragmentShader='uniform vec4 suitVolumes[18]; varying vec3 suitLightPoint;\n'+shader.fragmentShader.replace(
        '#include <lights_fragment_end>',`
        #include <lights_fragment_end>
        float eclipse=0.;
        for(int i=0;i<18;i+=2){
          vec4 a=suitVolumes[i],d=suitVolumes[i+1];
          vec3 v=suitLightPoint-a.xyz;
          v-=d.xyz*clamp(dot(v.xy,d.xy)*d.w,0.,1.);
          // Bias toward the light at a grazing edge. Keep skylight and
          // ground bounce visible under the pack and between the limbs.
          float ahead=smoothstep(.008,.067,-v.z);
          float edge=.022+clamp(-v.z,0.,1.)*.021;
          float r2=a.w*a.w;
          eclipse=max(eclipse,ahead*(1.-smoothstep(r2-edge*a.w,r2+edge*a.w,dot(v.xy,v.xy))));
        }
        reflectedLight.indirectDiffuse*=1.-.21*eclipse;
        reflectedLight.directDiffuse*=1.-.94*eclipse;
        reflectedLight.directSpecular*=1.-.94*eclipse;`);
    }
    for(const cloth of [hullFabric,upperCloth,gloveMat,bootCloth])cloth.onBeforeCompile=suitSun;

    // Average the lower half of the existing reflection strip once per site.
    // The colour of ice, soil or dust tints the diffuse return on the suit.
    const fieldBounce=new T.Vector3();
    for(let y=68;y<128;y+=8)for(let x=4;x<256;x+=8){
      const j=4*(y*256+x);
      fieldBounce.x+=sitePixels[j];fieldBounce.y+=sitePixels[j+1];fieldBounce.z+=sitePixels[j+2];
    }
    fieldBounce.multiplyScalar(1/Math.max(1,(fieldBounce.x+fieldBounce.y+fieldBounce.z)/3));
    fieldBounce.lerp(new T.Vector3(1,1,1),.39);
    const returnLight=new Set();
    function setSuitLight(obj){
      const mat=obj.material;
      if(!mat?.isMeshStandardMaterial||returnLight.has(mat))return;
      returnLight.add(mat);
      const old=mat.onBeforeCompile;
      const code=mat.customProgramCacheKey();
      mat.customProgramCacheKey=()=>code+'-surface-fill';
      mat.onBeforeCompile=function(shader,renderer){
        old.call(this,shader,renderer);
        shader.uniforms.fieldBounce={value:fieldBounce};
        shader.fragmentShader='uniform vec3 fieldBounce;\n'+shader.fragmentShader.replace(
          '#include <opaque_fragment>',`
          // Two broad lobes approximate light from the regolith and the
          // brighter horizon. Use world normals so they stay put during turns.
          vec3 suitN=inverseTransformDirection(normal,viewMatrix);
          vec3 towardEye=normalize(vViewPosition);
          float edgeCos=1.-clamp(dot(normal,towardEye),0.,1.);
          float below=.5-.5*suitN.y;
          float horizon=1.-abs(suitN.y);
          vec3 returnRGB=fieldBounce*(.046+.28*below)+vec3(.064,.080,.103)*horizon;
          float fabric=clamp((roughnessFactor-.61)*2.9,0.,1.);
          float fibre=edgeCos*edgeCos*(.48+.52*edgeCos);
          float ink=1.-smoothstep(.016,.26,dot(diffuseColor.rgb,vec3(.23,.67,.10)));
          // The open weave scatters more at grazing angles. A brushed rim
          // reflects the floor most clearly on the lower bevels of hardware.
          // Dark cloth takes colour from the site, with less direct
          // return at compressed edges. Use a broad fibre sheen on folds.
          outgoingLight+=returnRGB*diffuseColor.rgb*(.52+ink*(.40+.17*fabric));
          float clothDye=fabric*ink*smoothstep(.002,.031,diffuseColor.b-diffuseColor.r);
          vec3 muted=vec3(dot(outgoingLight,vec3(.21,.72,.07)));
          outgoingLight=mix(outgoingLight,muted,clothDye*.31);
          outgoingLight+=clothDye*fibre*vec3(.012,.013,.014);
          outgoingLight+=(.0005+.0019*horizon+.022*fibre)*mix(vec3(.88,.95,1.),fieldBounce,below)*ink*(.76+.35*fabric);
          vec3 returnRay=reflect(-inverseTransformDirection(towardEye,viewMatrix),suitN);
          float floorImage=1.-smoothstep(-.47,.18,returnRay.y);
          float satin=(.10+.90*metalnessFactor)*(1.-.81*roughnessFactor);
          outgoingLight+=fieldBounce*floorImage*satin*(.048+.069*fibre);
          #include <opaque_fragment>`);
      };
    }
    avatar.traverse(setSuitLight);
    drillAssembly.traverse(setSuitLight);
    setSuitLight(drillLine);

    // Include the final instanced landing gear, after batching.
    ship.traverse(o=>o.layers.enable(1));

    const playerForward = new T.Vector3();
    const shipDirection = new T.Vector3();
    const tempVector = new T.Vector3();
    function distanceToDeposit() { return Math.hypot(player.x - deposit.x, player.z - deposit.z); }
    function distanceToShip() { return Math.hypot(player.x - shipAt.x, player.z - shipAt.z); }
    function facingDeposit() {
      const dx = deposit.x - player.x;
      const dz = deposit.z - player.z;
      const d = Math.hypot(dx, dz) || 1;
      const fx = Math.sin(player.yaw);
      const fz = -Math.cos(player.yaw);
      const dot = clamp((dx * fx + dz * fz) / d, -1, 1);
      facingDepositState.angle = Math.acos(dot);
      facingDepositState.dot = dot;
      facingDepositState.distance = d;
      return facingDepositState;
    }
    const targetContactPoint = new T.Vector3();
    function targetContact(out) {
      const point = out || targetContactPoint;
      const active = Math.min(mined, clastContacts.length - 1);
      if (active < 0) return point.set(deposit.x, heightAt(deposit.x, deposit.z) + 0.12, deposit.z);
      const layout = clastLayout[active];
      const dx = player.x - (deposit.x + layout[0]);
      const dz = player.z - (deposit.z + layout[1]);
      const angle = Math.atan2(dz, dx);
      const bin = (Math.round(angle / (Math.PI * 2) * 64) + 64) % 64;
      const local = clastContacts[active][bin];
      return point.set(deposit.x + local.x, depositRoot.position.y + local.y, deposit.z + local.z);
    }

    function commit(patch) {
      if (disposed || typeof saveState !== 'function') return false;
      try {
        const saved = saveState(patch) === true;
        if (saved) noteSavedPose(patch);
        return saved;
      } catch (error) { return false; }
    }
    function positionPatch() {
      return {
        x: Number(player.x.toFixed(3)), z: Number(player.z.toFixed(3)),
        yaw: Number(player.yaw.toFixed(4)), oxygen: Number(oxygen.toFixed(3))
      };
    }
    function poseKey(patch) {
      return [patch.x, patch.z, patch.yaw, patch.oxygen].join('|');
    }
    function hasPose(patch) {
      return patch && ['x', 'z', 'yaw', 'oxygen'].every(key => Number.isFinite(patch[key]));
    }
    function noteSavedPose(patch) {
      if (hasPose(patch)) savedPoseKey = poseKey(patch);
    }
    savedPoseKey = poseKey(positionPatch());
    function saveSurfacePose() {
      if (disposed || leaving || phase !== 'surface') return false;
      const patch = positionPatch();
      if (poseKey(patch) === savedPoseKey) return true;
      if (!commit(patch)) {
        showMessage('Position save failed. The local route is still active.');
        return false;
      }
      checkpointTime = 0;
      checkpointX = player.x;
      checkpointZ = player.z;
      checkpointYaw = player.yaw;
      return true;
    }
    function oxygenPercent() {
      // Show the next lower integer only when its threshold is reached.
      return Math.max(0, Math.min(100, Math.ceil(oxygen - 1e-9)));
    }
    function updateOxygenDisplay() {
      const percent = oxygenPercent();
      if (percent === oxygenDisplay) return;
      oxygenDisplay = percent;
      if(showSuitAir)showSuitAir();
      ui.oxygen.textContent = 'O₂ ' + percent + '%';
      ui.reportButton.setAttribute('aria-label', 'Field report. Oxygen ' + percent + ' percent. Press R.');
      ui.reportButton.dataset.oxygen = oxygen <= 10 ? 'reserve' : oxygen <= 25 ? 'low' : 'normal';
    }
    function startOxygenReturn() {
      if (oxygen > 10 || phase !== 'surface' || oxygenReturnStarted) return;
      oxygenReturnStarted = true;
      if (shipWalk?.pin) cancelShipWalk();
      if (shipWalk) {
        showMessage('Oxygen reserve. Guided return is active.');
        return;
      }
      if (distanceToShip() > 2.9) {
        useBoardButton();
        if (shipWalk) showMessage('Oxygen reserve. Guided return to the ship started.');
        else showMessage('Oxygen reserve. Continue to the ship by the clear route.');
      } else {
        showMessage('Oxygen reserve. Board at the ship when ready.');
      }
    }
    function enterOxygenReserve() {
      if (oxygenReserveActive) return;
      oxygenReserveActive = true;
      scanActive = false;
      scanTime = 0;
      stopDrill(false);
      showMessage('Oxygen reserve. Return to the ship now.');
      checkpoint(0, true);
      startOxygenReturn();
    }
    function drainOxygen(amount) {
      if (!(amount > 0) || phase !== 'surface' || oxygen <= 10) return false;
      const previous = oxygen;
      oxygen = Math.max(10, oxygen - amount);
      updateOxygenDisplay();
      if (previous > 25 && oxygen <= 25) showMessage('Oxygen at 25%. Return to the ship soon.');
      if (oxygen <= 10) {
        enterOxygenReserve();
        return false;
      }
      return true;
    }
    function reportReturnPlan() {
      const start = { x: player.x, z: player.z };
      const ship = { x: shipAt.x, z: shipAt.z };
      const currentOxygen = oxygen;
      const blocked = () => ({ state: 'blocked', points: [start], ship, metres: 0, seconds: 0, cost: 0, oxygen: currentOxygen });
      if (Math.hypot(start.x - ship.x, start.z - ship.z) <= 2.9) {
        return { state: 'board', points: [start], ship, metres: 0, seconds: 0, cost: 0, oxygen: currentOxygen };
      }

      // The report always forecasts a return to the lander from here.
      const walking = !!shipWalk && !shipWalk.pin;
      const route = walking ? shipWalk.route : planShipReturn(start.x, start.z);
      const first = walking ? shipWalk.index : 0;
      if (!Array.isArray(route) || !Number.isInteger(first) || first < 0 || first >= route.length) return blocked();

      const points = [start], stopRadius = 2.899;
      let previous = start, yaw = Number.isFinite(player.yaw) ? player.yaw : 0;
      let metres = 0, turnSeconds = 0, reachedBoardZone = false;
      for (let i = first; i < route.length; i++) {
        const target = route[i];
        if (!target || !Number.isFinite(target.x) || !Number.isFinite(target.z)) return blocked();
        let x = target.x, z = target.z;
        const sx = previous.x - ship.x, sz = previous.z - ship.z;
        const vx = x - previous.x, vz = z - previous.z;
        const qa = vx * vx + vz * vz;
        const qb = 2 * (sx * vx + sz * vz);
        const qc = sx * sx + sz * sz - stopRadius * stopRadius;
        let t = null;
        if (qc <= 0) t = 0;
        else if (qa > 1e-14) {
          const discriminant = qb * qb - 4 * qa * qc;
          if (discriminant >= 0) {
            const entry = (-qb - Math.sqrt(discriminant)) / (2 * qa);
            if (entry >= 0 && entry <= 1) t = entry;
          }
        }
        if (t !== null) {
          x = previous.x + vx * t;
          z = previous.z + vz * t;
          reachedBoardZone = true;
        }
        const dx = x - previous.x, dz = z - previous.z;
        const length = Math.hypot(dx, dz);
        if (length > 1e-9) {
          const heading = Math.atan2(dx, -dz);
          turnSeconds += Math.abs(wrapAngle(heading - yaw)) / 1.8;
          metres += length;
          yaw = heading;
          points.push({ x, z });
        }
        if (reachedBoardZone) break;
        previous = { x, z };
      }
      if (!reachedBoardZone) return blocked();

      const walkSeconds = metres / surfacePace;
      const stowSeconds = drawSeconds * Math.max(0, drillDeployWeight);
      const seconds = walkSeconds + turnSeconds + stowSeconds;
      const cost = Math.min(.4 * (walkSeconds + turnSeconds), Math.max(0, currentOxygen - 10));
      return { state: walking ? 'walking' : 'ready', points, ship, metres, seconds, cost, oxygen: currentOxygen };
    }

    function pinBearing() {
      if (!surfacePin) return '';
      const dx = surfacePin.x - player.x, dz = surfacePin.z - player.z;
      const distance = Math.hypot(dx, dz);
      if (distance < .15) return 'Here';
      const angle = Math.atan2(dx, -dz) - player.yaw;
      const step = Math.round(angle * 4 / Math.PI);
      const direction = ['ahead', 'ahead right', 'right', 'back right', 'behind',
        'back left', 'left', 'ahead left'][((step % 8) + 8) % 8];
      return distance.toFixed(1) + ' m ' + direction;
    }
    function addPinControls(plan) {
      const map = ui.reportBody.querySelector('#fieldMap');
      if (!map || !map.querySelector('.px-route-map') || typeof createMars.returnMap !== 'function') return;
      const strip = document.createElement('div');
      strip.className = 'px-site-pin';
      strip.innerHTML = `
        <button type="button" data-surface-pin-set>
          <svg aria-hidden="true" viewBox="0 0 24 24"><path d="M12 22S4 14 4 9a8 8 0 0 1 16 0c0 5-8 13-8 13Z"/><circle cx="12" cy="9" r="2.6"/></svg>
          <span></span>
        </button>
        <div class="px-pin-guidance">
          <button type="button" data-surface-pin-walk disabled aria-describedby="px-pin-bearing"></button>
          <span role="status" id="px-pin-bearing" data-surface-pin-status></span>
        </div>
        <button type="button" data-surface-pin-clear aria-label="Clear pin" title="Clear pin">
          <svg aria-hidden="true" viewBox="0 0 24 24"><path d="M4 6h16M9 6V3h6v3M6 6l1 15h10l1-15M10 10v7m4-7v7"/></svg>
        </button>`;
      map.querySelector('.px-route-map').append(strip);
      const place = strip.querySelector('[data-surface-pin-set]');
      const clear = strip.querySelector('[data-surface-pin-clear]');
      const status = strip.querySelector('[data-surface-pin-status]');
      const walk = strip.querySelector('[data-surface-pin-walk]');
      function refresh() {
        place.querySelector('span').textContent = surfacePin ? 'Move pin' : 'Pin here';
        place.title = surfacePin ? 'Move pin to your position' : 'Mark your position';
        place.setAttribute('aria-label', place.querySelector('span').textContent);
        clear.hidden = !surfacePin;
        const nearby = surfacePin && Math.hypot(surfacePin.x - player.x, surfacePin.z - player.z) <= .45;
        walk.disabled = !surfacePin || (nearby && !shipWalk?.pin) || oxygen <= 25 || !!pendingFlight || !!(shipWalk && !shipWalk.pin);
        walk.textContent = walk.disabled ? '' : shipWalk?.pin ? 'Resume walk' : 'Walk to pin';
        status.textContent = surfacePin && !nearby && oxygen <= 25
          ? 'Low O₂ for pin walk · ' + pinBearing() : pinBearing();
      }
      function change(point) {
        if (disposed || leaving || phase !== 'surface' || !ui.fieldDialog.open || map.hidden) return;
        const old = field.waypoints;
        const waypoints = old && typeof old === 'object' && !Array.isArray(old) ? { ...old } : {};
        if (point) waypoints[siteId] = point;
        else delete waypoints[siteId];
        // Submit the pose and pin together. Never edit the existing map in place.
        if ((point && !validPin(point)) || !commit({ ...positionPatch(), waypoints })) {
          status.textContent = 'Pin not saved. Try again.';
          return;
        }
        if (shipWalk?.pin) cancelShipWalk();
        surfacePin = point;
        plan.pin = point;
        // Update just the plot. Keep keyboard focus and the live status node.
        const template = document.createElement('template');
        template.innerHTML = createMars.returnMap(plan);
        map.querySelector('.px-route-map-plot').replaceWith(template.content.querySelector('.px-route-map-plot'));
        if (!point) place.focus({ preventScroll: true });
        refresh();
        if (!point) status.textContent = 'Pin cleared';
      }
      place.addEventListener('click', () => {
        const { x, z } = positionPatch();
        change({ x, z });
      });
      walk.addEventListener('click', () => {
        if (disposed || leaving || phase !== 'surface' || !ui.fieldDialog.open || map.hidden ||
            !surfacePin || pendingFlight || oxygen <= 25 || walk.disabled) return;
        if (shipWalk) {
          if (shipWalk.pin) closeFieldReport();
          return;
        }
        const trip = planPinWalk(surfacePin);
        if (!trip.route) {
          walk.textContent = '';
          status.textContent = trip.error;
          walk.disabled = true;
          place.focus({ preventScroll: true });
          return;
        }
        closeFieldReport();
        startGuidedWalk(trip.route, surfacePin);
      });
      clear.addEventListener('click', () => change(null));
      refresh();
    }
    function openFieldReport() {
      if (disposed || leaving || phase !== 'surface' || ui.fieldDialog.open) return;
      releaseAll(true, false);
      saveSurfacePose();
      suit?.interrupt();
      const plan = reportReturnPlan();
      plan.pin = surfacePin;
      let html = null;
      if (typeof options.report === 'function') {
        try {
          html = options.report({ gravity, gravityKnown, distance: distanceToShip(), scanned: !!scanned, mined, clay, oxygen: oxygenPercent(), returnPlan: plan });
        } catch (error) {
          html = null;
        }
      }
      if (typeof html === 'string') ui.reportBody.innerHTML = html;
      else ui.reportBody.textContent = 'Field report is unavailable.';
      addPinControls(plan);
      reportRoute.querySelector('span').textContent = shipWalk && !shipWalk.pin ? 'Resume walk'
        : distanceToShip() <= 2.9 ? 'Back to ship controls' : 'Walk to ship';
      setReportView(false);
      ui.fieldDialog.showModal();
      ui.reportBody.scrollTop = 0;
      ui.reportClose.focus({ preventScroll: true });
    }
    function closeFieldReport() {
      if (ui.fieldDialog.open) ui.fieldDialog.close();
    }
    function showMessage(message, prompt = false) {
      ui.message.classList.toggle('missionPrompt', prompt);
      ui.message.textContent = message;
      ui.message.classList.add('is-visible');
      messageTime = 3.2;
    }
    function updateCargoVisual() {
      for (let i = 0; i < cargoSlots.length; i++) {
        cargoSlots[i][0].visible = i < clay;
        cargoSlots[i][1].visible = i < clay;
      }
      ui.clay.textContent = String(clay);
    }
    updateCargoVisual();

    function setSurface() {
      if (descentSaved) return true;
      const ok = commit(Object.assign({ phase: 'surface' }, positionPatch()));
      if (ok) {
        phase = 'surface';
        descentSaved = true;
        phaseTime = 0;
        player.x = Number(field.x) || player.x;
        player.z = Number(field.z) || player.z;
        updateHud(0);
        if (!freeExploreEnabled()) {
          showMessage('Touchdown at ' + siteName + '.' + (clay>=3 ? ' Cargo full.'
            : mined>=deposit.total ? ' This seam is empty.'
            : scanned ? ` Follow the ${resource} marker.` : ' Survey the ' + depositNoun + '.'), true);
        }
        if (oxygen <= 10) startOxygenReturn();
        return true;
      }
      descentRetry = 1.4;
      showMessage('Touchdown save failed. The landing will retry.');
      return false;
    }

    function beginAbort() {
      if (phase !== 'descent' || leaving) return;
      // A restart during the climb must never resume a cancelled landing.
      if (!commit({phase:'abort',abortAt:phaseTime})) {
        showMessage('Cannot save the abort. Free storage and try again.');
        return;
      }
      abortStart = phaseTime;
      phase = 'abort';
      phaseTime = 0;
      showMessage('Landing aborted. Returning to orbit.');
      releaseAll();
    }

    function beginAscent() {
      if (phase !== 'surface' || leaving) return;
      const d = distanceToShip();
      if (d > 2.9) {
        showMessage(d<4.8?'Move around the landing legs. Board within 2.9 m.':
          'Follow the ship marker. Move within 2.9 m to board.');
        return;
      }
      releaseAll(false, false);
      if (!commit(Object.assign({ phase: 'ascent' }, positionPatch()))) {
        showMessage('Lift-off save failed. Stay on the surface and try again.');
        return;
      }
      // A pilot can board during a scan at the edge of the ramp.
      updateSurveySight(false, false);
      phase = 'ascent';
      requestBasin();
      phaseTime = 0;
      planWalk(true);
      showMessage('Cargo secured. Boarding and lifting off.');
    }

    function extractionLimit() {
      if (clay >= 3) return 'Cargo is full. Return to the ship.';
      if (mined >= deposit.total) return 'The ' + siteName + ' ' + resource + ' seam is depleted.';
      return '';
    }
    function beginScan(event) {
      // Tool shortcuts must respect a guided walk, just like the disabled
      // buttons. Movement, looking and Stop still cancel the route.
      if (phase !== 'surface' || disposed || leaving || scanActive || drillActive || shipWalk || ui.fieldDialog.open) return;
      if (oxygen <= 10) {
        showMessage('Oxygen reserve. Return to the ship before scanning.');
        return;
      }
      if (freeWalkActive() && (!scanned || !extractionLimit())) {
        const sight = facingDeposit();
        if (scanned || sight.distance > 15 || sight.angle > scanLimit) {
          if (ui.scan.disabled) return;
          // A pointer click on Locate must not take the Space shortcut
          // away from the drill. Keyboard activation keeps button focus.
          if (event?.detail > 0) root.focus({ preventScroll: true });
          locating = !locating;
          updateHud(0);
          return;
        }
      }
      if (scanned) {
        showMessage(extractionLimit() || `${capitalResource} scan complete. Hold the drill on the target.`);
        return;
      }
      const target = facingDeposit();
      if (target.distance > 15) {
        showMessage('Move within 15 m of the ' + depositNoun + ' to scan.');
        return;
      }
      if (target.angle > scanLimit) {
        showMessage('Turn toward the ' + depositNoun + ', then scan.');
        return;
      }
      scanTime = 0;
      scanActive = true;
      scanPlane.set(Math.cos(player.yaw), Math.sin(player.yaw), -1.47, 0);
      stopDrill();
      suit?.scan?.(false, -.22);
      // The tracker and target are enough. Keep any low oxygen warning.
      if (oxygen > 25) {
        messageTime = 0;
        ui.message.classList.remove('is-visible');
      }
    }

    // Only the initiating finger or key can release a hold. Interruptions still stop all input.
    const cutFailed = `Save failed. No ${resource} removed. Free space and retry.`;
    function beginDrill(owner = 'script') {
      if (disposed || leaving || phase !== 'surface') return;
      if (oxygen <= 10) {
        showMessage('Oxygen reserve. Return to the ship before drilling.');
        return;
      }
      if (drillActive || scanActive || shipWalk) return;
      if (!scanned) {
        showMessage('Scan the ' + depositNoun + ' before drilling.');
        return;
      }
      const limit = extractionLimit();
      if (limit) {
        showMessage(limit);
        return;
      }
      const target = facingDeposit();
      if (target.distance > 4.35) {
        showMessage(`Move within 4.35 m of the ${resource} seam.`);
        return;
      }
      if (target.angle > 0.3) {
        showMessage(`Aim at the ${resource} seam before holding the drill.`);
        return;
      }
      if (ui.message.textContent === cutFailed) {
        messageTime = 0;
        ui.message.classList.remove('is-visible');
        ui.message.textContent = '';
      }
      drillOwner = owner;
      drillActive = true;
      scanActive = false;
      drillTime = 0;
      ui.drill.classList.add('is-held');
    }

    function stopDrill(savePose = true) {
      coreStrike.w = 0;
      const wasActive = drillActive;
      if(wasActive)suit?.drill(0,0);
      drillOwner = null;
      drillActive = false;
      drillTime = 0;
      ui.drill.classList.remove('is-held');
      if (wasActive && savePose && phase === 'surface') saveSurfacePose();
    }

    function releaseAll(keepRoute = false, saveDrill = true) {
      suit?.stop();
      if (keepRoute !== true) cancelShipWalk();
      keys.clear();
      heldButtons.clear();
      lastPointer = null;
      scanActive = false;
      scanTime = 0;
      stopDrill(saveDrill);
    }

    function boardAction() {
      if (orbitRetry) return 'retry';
      if (phase !== 'surface') return phase;
      return shipWalk ? 'stop' : distanceToShip() <= 2.9 ? 'board' : 'walk';
    }

    function useBoardButton(event) {
      if (event) {
        const pressed = event.detail ? boardPress : boardKey;
        boardKey = boardPress = null;
        if (pressed && pressed !== boardAction()) return;
      }
      if (disposed || leaving) return;
      if (orbitRetry) { tryLeave(phase === 'abort'); return; }
      if (phase === 'descent') { beginAbort(); return; }
      if (phase !== 'surface') return;
      if (shipWalk) { cancelShipWalk(); return; }
      if (distanceToShip() <= 2.9) {
        // A second tap at the edge of the boarding zone must not launch.
        if (phaseTime - lastWalkStart >= .45) beginAscent();
        return;
      }
      const route = planShipReturn(player.x, player.z);
      if (!route?.length) {
        showMessage('Path blocked. Walk around the obstacle and try again.');
        return;
      }
      startGuidedWalk(route);
    }

    // Plan only on request. Check the way home from the actual endpoint,
    // including turn time, before spending any oxygen on the outbound leg.
    function planPinWalk(pin) {
      const route = planShipReturn(player.x, player.z, pin);
      if (!route?.length) return {error: 'Pin blocked'};
      const end = route[route.length - 1];
      const home = Math.hypot(end.x - shipAt.x, end.z - shipAt.z) <= 2.9
        ? [] : planShipReturn(end.x, end.z);
      if (!home) return {error: 'No way back'};
      let seconds = 0, yaw = player.yaw, previous = player;
      for (const leg of [route, home]) {
        for (const point of leg) {
          const dx = point.x - previous.x, dz = point.z - previous.z;
          const heading = Math.atan2(dx, -dz);
          seconds += Math.abs(wrapAngle(heading - yaw)) / 1.8 + Math.hypot(dx, dz) / surfacePace;
          // Allow time for the boots to start moving after each turn.
          seconds += .25;
          yaw = heading;
          previous = point;
        }
      }
      if (oxygen - seconds * .4 <= 25) return {error: 'Low O₂ for trip'};
      return {route};
    }

    function startGuidedWalk(route, pin = null) {
      releaseAll();
      messageTime = 0;
      ui.message.classList.remove('is-visible');
      let total = 0, previous = player;
      for (const point of route) {
        total += Math.hypot(point.x - previous.x, point.z - previous.z);
        point.along = total;
        previous = point;
      }
      lastWalkStart = phaseTime;
      shipWalk = {route, pin, index: 0, total, progress: 0, stalled: 0};
      updateHud(0);
    }

    // Plan a one-shot walk to a clear point within boarding range of the lander.
    function planShipReturn(startX, startZ, pin = null) {
      if (!Number.isFinite(startX) || !Number.isFinite(startZ) ||
          Math.abs(startX) > 48 || Math.abs(startZ) > 48) return null;
      const pinWalk = pin !== null && pin !== undefined;
      if (pinWalk && (!Number.isFinite(pin.x) || !Number.isFinite(pin.z) ||
          Math.abs(pin.x) > 48 || Math.abs(pin.z) > 48)) return null;

      const clearance = 0.06;
      const boardRadius = 2.82;
      const disks=walkRocks.disks;

      const ramp = {
        minX: shipAt.x + 1.45, maxX: 1.58,
        minZ: shipAt.z - 1.5, maxZ: shipAt.z + 1.5
      };
      function inRamp(x, z, pad) {
        return x >= ramp.minX - pad && x <= ramp.maxX + pad &&
          z >= ramp.minZ - pad && z <= ramp.maxZ + pad;
      }

      const corridorPad = 5.5;
      const targetX = pinWalk ? pin.x : shipAt.x;
      const targetZ = pinWalk ? pin.z : shipAt.z;
      const box = {
        minX: Math.max(-48, Math.min(startX, targetX) - corridorPad),
        maxX: Math.min(48, Math.max(startX, targetX) + corridorPad),
        minZ: Math.max(-48, Math.min(startZ, targetZ) - corridorPad),
        maxZ: Math.min(48, Math.max(startZ, targetZ) + corridorPad)
      };
      // Disks outside this expanded box cannot touch any planner segment.
      const localDisks = disks.filter(d =>
        d.x + d.r + clearance >= box.minX && d.x - d.r - clearance <= box.maxX &&
        d.z + d.r + clearance >= box.minZ && d.z - d.r - clearance <= box.maxZ);

      function pointClear(x, z) {
        if (x < box.minX || x > box.maxX || z < box.minZ || z > box.maxZ) return false;
        for (const disk of localDisks) {
          const r = disk.r + clearance;
          const dx = x - disk.x, dz = z - disk.z;
          if (dx * dx + dz * dz < r * r - 1e-10) return false;
        }
        return !inRamp(x, z, clearance);
      }

      // Allow the first segment to leave a start collider. A disk escape must
      // move outward. A ramp escape must use a nearest edge so it cannot cross
      // the full ramp before it leaves the rectangle.
      function segmentClear(ax, az, bx, bz, escapingStart) {
        const vx = bx - ax, vz = bz - az;
        const length2 = vx * vx + vz * vz;
        for (const disk of localDisks) {
          const r = disk.r + clearance, r2 = r * r;
          const sx = ax - disk.x, sz = az - disk.z;
          const ex = bx - disk.x, ez = bz - disk.z;
          const start2 = sx * sx + sz * sz;
          if (escapingStart && start2 < r2) {
            if (ex * ex + ez * ez < r2 - 1e-10) return false;
            if (start2 > 1e-10 && sx * vx + sz * vz < -1e-9) return false;
            continue;
          }
          const t = length2 > 0
            ? Math.max(0, Math.min(1, -(sx * vx + sz * vz) / length2)) : 0;
          const dx = sx + t * vx, dz = sz + t * vz;
          if (dx * dx + dz * dz < r2 - 1e-10) return false;
        }

        const minX = ramp.minX - clearance, maxX = ramp.maxX + clearance;
        const minZ = ramp.minZ - clearance, maxZ = ramp.maxZ + clearance;
        if (escapingStart && inRamp(ax, az, clearance)) {
          if (inRamp(bx, bz, clearance)) return false;
          const exits = [
            { side: 'left', distance: ax - minX, t: vx < 0 ? (minX - ax) / vx : Infinity },
            { side: 'right', distance: maxX - ax, t: vx > 0 ? (maxX - ax) / vx : Infinity },
            { side: 'low', distance: az - minZ, t: vz < 0 ? (minZ - az) / vz : Infinity },
            { side: 'high', distance: maxZ - az, t: vz > 0 ? (maxZ - az) / vz : Infinity }
          ];
          const nearest = Math.min(...exits.map(e => e.distance));
          const exit = exits.reduce((best, e) => e.t < best.t ? e : best);
          return exit.distance <= nearest + 0.08;
        }

        // Segment intersection with the expanded ramp rectangle.
        let enter = 0, leave = 1;
        for (const [origin, delta, low, high] of [
          [ax, vx, minX, maxX], [az, vz, minZ, maxZ]
        ]) {
          if (Math.abs(delta) < 1e-12) {
            if (origin < low || origin > high) { enter = 1; leave = 0; break; }
          } else {
            let t0 = (low - origin) / delta, t1 = (high - origin) / delta;
            if (t0 > t1) { const swap = t0; t0 = t1; t1 = swap; }
            enter = Math.max(enter, t0);
            leave = Math.min(leave, t1);
            if (enter > leave) break;
          }
        }
        return enter > leave || leave < 0 || enter > 1;
      }

      if (!pinWalk && Math.hypot(startX - shipAt.x, startZ - shipAt.z) <= 2.9 &&
          pointClear(startX, startZ)) return [];

      // First test the common case. A clear direct segment needs no graph or
      // search allocation. The nearest clear point is stable across calls.
      let directGoal = null;
      const goals = [];
      // Walk to the mark itself whenever it has full foot clearance.
      // A player can also place a pin against the edge of a rock. Only
      // then look for the nearest safe ring, never beyond 39 cm.
      const radii = pinWalk ? [0, .12, .24, .33, .39] : [boardRadius];
      for (const radius of radii) {
        const goalCount = pinWalk ? (radius ? 32 : 1) : 96;
        for (let i = 0; i < goalCount; i++) {
          const angle = i * Math.PI * 2 / goalCount;
          const x = targetX + radius * Math.cos(angle);
          const z = targetZ + radius * Math.sin(angle);
          if (!pointClear(x, z)) continue;
          const goal = { x, z, directDistance: Math.hypot(x - startX, z - startZ) };
          if (pinWalk && goal.directDistance < .025) continue;
          goals.push(goal);
          if (segmentClear(startX, startZ, x, z, true) &&
              (!directGoal || goal.directDistance < directGoal.directDistance)) directGoal = goal;
        }
        if (goals.length) break;
      }
      if (!goals.length) return null;
      if (directGoal) return [{ x: directGoal.x, z: directGoal.z }];

      // No target has a clear direct segment. Build a small visibility graph
      // from safe points around nearby circles and the ramp corners.
      const nodes = [{ x: startX, z: startZ, goal: false }];
      for (const disk of localDisks) {
        const radius = disk.r + 0.18;
        for (let i = 0; i < 16; i++) {
          const angle = i * Math.PI / 8;
          const x = disk.x + radius * Math.cos(angle);
          const z = disk.z + radius * Math.sin(angle);
          if (pointClear(x, z)) {
            nodes.push({ x, z, goal: false });
          }
        }
      }
      const cornerPad = 0.18;
      for (const [x, z] of [
        [ramp.minX - cornerPad, ramp.minZ - cornerPad],
        [ramp.maxX + cornerPad, ramp.minZ - cornerPad],
        [ramp.minX - cornerPad, ramp.maxZ + cornerPad],
        [ramp.maxX + cornerPad, ramp.maxZ + cornerPad]
      ]) {
        if (pointClear(x, z)) {
          nodes.push({ x, z, goal: false });
        }
      }
      for (const goal of goals) nodes.push({ x: goal.x, z: goal.z, goal: true });

      const count = nodes.length;
      const closed = new Uint8Array(count);
      const distances = new Float64Array(count);
      distances.fill(Infinity);
      const parent = new Int32Array(count);
      parent.fill(-1);
      const heapIds = [], heapCosts = [];
      function heuristic(id) {
        const node = nodes[id];
        if (pinWalk) return Math.max(0, Math.hypot(node.x - pin.x, node.z - pin.z) - 0.4);
        return Math.max(0, Math.hypot(node.x - shipAt.x, node.z - shipAt.z) - boardRadius);
      }
      function heapPush(id, cost) {
        let at = heapIds.length;
        heapIds.push(id);
        heapCosts.push(cost);
        while (at > 0) {
          const up = (at - 1) >> 1;
          if (heapCosts[up] <= cost) break;
          heapIds[at] = heapIds[up]; heapCosts[at] = heapCosts[up]; at = up;
        }
        heapIds[at] = id; heapCosts[at] = cost;
      }
      let poppedCost = 0;
      function heapPop() {
        const id = heapIds[0];
        poppedCost = heapCosts[0];
        const lastId = heapIds.pop(), lastCost = heapCosts.pop();
        if (heapIds.length) {
          let at = 0;
          while (true) {
            const left = at * 2 + 1, right = left + 1;
            if (left >= heapIds.length) break;
            const child = right < heapIds.length && heapCosts[right] < heapCosts[left] ? right : left;
            if (heapCosts[child] >= lastCost) break;
            heapIds[at] = heapIds[child]; heapCosts[at] = heapCosts[child]; at = child;
          }
          heapIds[at] = lastId; heapCosts[at] = lastCost;
        }
        return id;
      }

      for (let id = 1; id < count; id++) {
        if (!segmentClear(startX, startZ, nodes[id].x, nodes[id].z, true)) continue;
        const length = Math.hypot(nodes[id].x - startX, nodes[id].z - startZ);
        distances[id] = length;
        parent[id] = 0;
        heapPush(id, length + heuristic(id));
      }
      if (!heapIds.length) return null;

      let end = -1;
      while (heapIds.length) {
        const id = heapPop(), f = poppedCost;
        if (closed[id] || f > distances[id] + heuristic(id) + 1e-8) continue;
        if (nodes[id].goal) { end = id; break; }
        closed[id] = 1;
        const a = nodes[id];
        for (let next = 1; next < count; next++) {
          if (closed[next]) continue;
          const b = nodes[next];
          const distance = distances[id] + Math.hypot(b.x - a.x, b.z - a.z);
          if (distance + 1e-9 < distances[next] && segmentClear(a.x, a.z, b.x, b.z, false)) {
            distances[next] = distance;
            parent[next] = id;
            heapPush(next, distance + heuristic(next));
          }
        }
      }
      if (end < 0) return null;

      const route = [];
      for (let id = end, n = 0; id > 0 && n < count; id = parent[id], n++) {
        route.push({ x: nodes[id].x, z: nodes[id].z });
      }
      route.reverse();
      if (!route.length) return null;

      // Remove visible intermediate points while keeping every leg clear.
      const anchors = [{ x: startX, z: startZ }, ...route];
      const result = [];
      let from = 0;
      while (from < anchors.length - 1) {
        let to = anchors.length - 1;
        while (to > from + 1 && !segmentClear(
          anchors[from].x, anchors[from].z, anchors[to].x, anchors[to].z, from === 0
        )) to--;
        if (!segmentClear(anchors[from].x, anchors[from].z, anchors[to].x, anchors[to].z, from === 0)) return null;
        const point = anchors[to];
        const last = result[result.length - 1];
        if (pinWalk || !last || Math.hypot(point.x - last.x, point.z - last.z) > 0.08) {
          result.push({ x: point.x, z: point.z });
        }
        from = to;
      }
      return result;
    }

    function cancelShipWalk() {
      if (!shipWalk) return;
      if(distanceToShip()>2.9)pendingFlight=null;
      shipWalk = null;
      pace = 0;
      updateHud(0);
    }

    // Steer through the ordinary walk solver. Turn on planted feet and
    // let the drill finish retracting before turning away from the cut.
    function guideToShip(move, dt) {
      const walk = shipWalk;
      if (!dt || drillDeployWeight > 0) return;
      let point = walk.route[walk.index];
      let d = Math.hypot(point.x - player.x, point.z - player.z);
      if (d < .014 && walk.index + 1 < walk.route.length) {
        point = walk.route[++walk.index];
        d = Math.hypot(point.x - player.x, point.z - player.z);
      }
      const angle = wrapAngle(Math.atan2(point.x - player.x, player.z - point.z) - player.yaw);
      move.turn = clamp(angle / (1.8 * dt), -1, 1);
      if (Math.abs(angle) <= 1.8 * dt) move.forward = Math.min(1, d / (surfacePace * dt));
      const progress = point.along - d;
      if (progress > walk.progress + .001) {
        walk.progress = progress;
        walk.stalled = 0;
      } else if ((walk.stalled += dt) > 2.6) {
        cancelShipWalk();
        move.forward = move.turn = 0;
        showMessage('Path blocked. Walk around the obstacle and try again.');
      }
    }

    function wrapAngle(angle) {
      while (angle > Math.PI) angle -= Math.PI * 2;
      while (angle < -Math.PI) angle += Math.PI * 2;
      return angle;
    }

    function movementState() {
      function has(code, action) {
        if (keys.has(code)) return true;
        for (const value of heldButtons.values()) if (value === action) return true;
        return false;
      }
      const forward = (has('KeyW', 'forward') || has('ArrowUp', 'forward') ? 1 : 0) - (has('KeyS', 'back') || has('ArrowDown', 'back') ? 1 : 0);
      const turn = (has('ArrowRight', 'right') || has('KeyE', 'right') ? 1 : 0) - (has('ArrowLeft', 'left') || has('KeyQ', 'left') ? 1 : 0);
      const strafe = (keys.has('KeyD') ? 1 : 0) - (keys.has('KeyA') ? 1 : 0);
      return { forward: forward, turn: turn, strafe: strafe };
    }

    // The loaded boot must stay within leg reach until the other boot
    // takes the weight. Share the speed limits with the foot planner.
    const surfacePace = 1.75, sidePace = .55;
    let pace = 0;
    function updatePlayer(dt) {
      if (phase !== 'surface') return;
      const move = movementState();
      if (shipWalk) guideToShip(move, dt);
      const beforeX = player.x;
      const beforeZ = player.z;
      const beforeYaw = player.yaw;
      player.yaw = wrapAngle(player.yaw + move.turn * 1.8 * dt);
      const fx = Math.sin(player.yaw), fz = -Math.cos(player.yaw);
      const rx = Math.cos(player.yaw), rz = Math.sin(player.yaw);
      // Allow a loaded boot to leave the ground before a reversal.
      // On release or interruption, stop immediately with no coasting.
      if (!move.forward && !move.strafe) pace = 0;
      const lateral = move.strafe * (sidePace / surfacePace);
      let vx = fx * move.forward + rx * lateral;
      let vz = fz * move.forward + rz * lateral;
      if (vx * walkWorldX + vz * walkWorldZ < -.15) pace = 0;
      if (move.forward || move.strafe) pace = Math.min(1, pace + dt / .182);
      vx *= pace;
      vz *= pace;
      const length = Math.hypot(vx, vz);
      if (length > 1) { vx /= length; vz /= length; }
      const speed = surfacePace;
      player.x = clamp(player.x + vx * speed * dt, -48, 48);
      player.z = clamp(player.z + vz * speed * dt, -48, 48);
      walkRocks.resolve(player,beforeX,beforeZ);
      // Keep walking players on the outside of the ramp side rails.
      // The automatic boarding walk uses the open end of the ramp.
      if(player.x<1.58 && player.x>shipAt.x+1.45 && Math.abs(player.z-shipAt.z)<1.5){
        const side=beforeZ>=shipAt.z?1:-1;
        if(beforeX>=1.58)player.x=1.58;
        else if(Math.abs(beforeZ-shipAt.z)>=1.5)player.z=shipAt.z+side*1.5;
      }
      if (shipWalk && !shipWalk.pin && distanceToShip() <= 2.899) {
        cancelShipWalk();
        checkpoint(0, true);
      }
      const movedX = player.x - beforeX;
      const movedZ = player.z - beforeZ;
      const movedDistance = Math.hypot(movedX, movedZ);
      const moving = movedDistance > 0.0001;
      const actualSpeed = dt > 0 ? movedDistance / dt : 0;
      walkWeight += (clamp(actualSpeed / speed, 0, 1) - walkWeight) * (1 - Math.exp(-dt * 10));
      if (moving) {
        walkWorldX = movedX / movedDistance;
        walkWorldZ = movedZ / movedDistance;
      }
      const moveForwardX = Math.sin(player.yaw), moveForwardZ = -Math.cos(player.yaw);
      const moveRightX = Math.cos(player.yaw), moveRightZ = Math.sin(player.yaw);
      walkForward = walkWorldX * moveForwardX + walkWorldZ * moveForwardZ;
      walkRight = walkWorldX * moveRightX + walkWorldZ * moveRightZ;
      if (moving || Math.abs(player.yaw - beforeYaw) > 0.001) {
        const target = facingDeposit();
        if (scanActive && (target.distance > 15 || target.angle > scanLimit)) {
          scanActive = false;
          scanTime = 0;
          showMessage(isCinder ? 'Scan cancelled. Keep the ' + depositNoun + ' in range and aim.'
            : 'Scan cancelled. Keep the outcrop in range and aim.');
        }
        if (drillActive && (target.distance > 4.35 || target.angle > 0.3)) {
          stopDrill();
          showMessage('Drilling stopped. Move into range and aim at the seam.');
        }
      }
      if (moving || Math.abs(player.yaw - beforeYaw) > 0.001) drainOxygen(0.4 * dt);
      if (shipWalk?.pin) {
        // Stop at the clear endpoint, even when the pin is beside a rock.
        const end = shipWalk.route[shipWalk.route.length - 1];
        if (oxygen <= 25 || Math.hypot(player.x - end.x, player.z - end.z) <= .025) {
          cancelShipWalk();
          lastWalkStart = phaseTime;
          if (oxygen > 25) showMessage('Pin reached.');
          checkpoint(0, true);
        }
      }
    }

    const sparkOffset = new T.Vector3();
    function createSparks() {
      // updateDrill calls this only after the visible bit has seated on the rock.
      const point = drillTipWorld;
      // Eject small chips from the bit face, towards the operator.
      const dx=player.x-point.x,dz=player.z-point.z;
      const norm=1/Math.max(.001,Math.hypot(dx,dz));
      const nx=dx*norm,nz=dz*norm;
      for (let i = 0; i < 3; i++) {
        const item = sparks.find(function (spark) { return spark.life <= 0; });
        if (!item) return;
        item.life = (0.20 + random() * 0.24) * Math.min(3,flightScale);
        const side=(random()-.5)*.58;
        item.vy = 0.12 + random() * 0.30;
        const speed=.16+random()*.22;
        item.vx=nx*speed-nz*side;
        item.vz=nz*speed+nx*side;
        const spread=(random()-.5)*.044;
        const rise=random()*.008,offset=.006+random()*.012;
        item.mesh.position.copy(point).add(sparkOffset.set(nx*offset-nz*spread,rise,nz*offset+nx*spread));
        item.size=.007+random()*.012;
        item.mesh.rotation.set(spread*30,side*7,speed*8);
        item.spinX=(side<0?-1:1)*(.7+speed*6);
        item.spinY=(spread<0?-1:1)*(.8+Math.abs(side)*4);
        item.spinZ=(rise<.004?-1:1)*(1.2+Math.abs(spread)*42);
        item.grounded=false;
        item.mesh.visible = true;
      }
    }

    function updateSparks(dt) {
      let count=0;
      for (const item of sparks) {
        if (item.life <= 0) continue;
        item.life -= dt;
        if(item.life>0) {
          const fade=Math.min(1,item.life/.085);
          const halfHeight=item.size*fade*.58;
          if(!item.grounded) {
            item.mesh.position.x += item.vx*dt;
            item.mesh.position.y += (item.vy-.5*gravity*dt)*dt;
            item.mesh.position.z += item.vz*dt;
            item.vy -= gravity*dt;
            const support=meshHeight(item.mesh.position.x,item.mesh.position.z);
            if(item.mesh.position.y-halfHeight<=support) {
              item.grounded=true;
              item.floorY=support;
              item.mesh.position.y=support+halfHeight;
              item.vx=item.vz=0;
              item.vy=0;
              item.spinX*=.22;
              item.spinY*=.22;
              item.spinZ*=.22;
            }
          } else {
            item.mesh.position.y=item.floorY+halfHeight;
          }
          item.mesh.rotation.x += item.spinX*dt;
          item.mesh.rotation.y += item.spinY*dt;
          item.mesh.rotation.z += item.spinZ*dt;
          item.mesh.scale.setScalar(item.size*fade);
          item.mesh.updateMatrix();
          fragments.setMatrixAt(count++,item.mesh.matrix);
        }
      }
      fragments.count=count;
      if(count) fragments.instanceMatrix.needsUpdate=true;
    }

    const silhouette=Array.from({length:22},()=>new T.Vector2());
    const bootShadowContact=new T.Vector2();
    const cast=mesh(scene,new T.PlaneGeometry(3.8,3.8,12,12),material(new T.ShaderMaterial({
      uniforms:{p:{value:silhouette},extent:{value:1},contact:{value:bootShadowContact}}, transparent:true, depthWrite:false,
      vertexShader:`uniform float extent; varying vec2 q; void main(){q=vec2(position.x,-position.y)*extent;
        gl_Position=projectionMatrix*modelViewMatrix*vec4(position,1.);}`,
      fragmentShader:`varying vec2 q; uniform vec2 p[22]; uniform vec2 contact;
        float limb(vec2 a,vec2 b,float r) {
          vec2 d=b-a;
          float t=clamp(dot(q-a,d)/max(dot(d,d),.0001),0.,1.);
          return length(q-a-d*t)-r;
        }
        void main(){
          float m=min(limb(p[0],p[1],.29),length(q-p[2])-.235);
          m=min(m,limb(p[3],p[4],.205));
          m=min(m,min(limb(p[5],p[6],.122),limb(p[6],p[7],.122)));
          m=min(m,min(limb(p[8],p[9],.122),limb(p[9],p[10],.122)));
          float leftBoot=limb(p[7],p[20],.115);
          float rightBoot=limb(p[10],p[21],.115);
          m=min(m,min(leftBoot,rightBoot));
          m=min(m,min(limb(p[11],p[12],.098),limb(p[12],p[13],.098)));
          m=min(m,min(limb(p[14],p[15],.098),limb(p[15],p[16],.098)));
          m=min(m,min(limb(p[17],p[18],.082),limb(p[18],p[19],.047)));
          float body=(1.-smoothstep(-.034,.069,m))*.46;
          float left=(1.-smoothstep(-.014,.056,leftBoot))*contact.x;
          float right=(1.-smoothstep(-.014,.056,rightBoot))*contact.y;
          gl_FragColor=vec4(.095,.056,.046,min(.68,body+max(left,right)*.22));
        }`
    })));
    cast.rotation.x=-Math.PI/2;
    const projectPoint=new T.Vector3();
    function projectSuitPoint(index,node,lx,ly,lz){
      const q=projectPoint.set(lx,ly,lz).applyMatrix4(node.matrixWorld);
      let t=Math.max(0,(q.y-floorAt(q.x,q.z))/solar.y);
      for(let step=0;step<2;step++){
        const gx=q.x-t*solar.x,gz=q.z-t*solar.z;
        t=Math.max(0,(q.y-floorAt(gx,gz))/solar.y);
      }
      silhouette[index].set(q.x-t*solar.x,q.z-t*solar.z);
    }
    function projectSuit(){
      // The receiver follows floorAt across the ramp, deck and soil.
      cast.visible=avatar.visible && (!rampWalk || player.x-shipAt.x>1.85);
      avatarShadow.visible=avatar.visible;
      if(!avatar.visible)return;
      // The foot solver has already sampled both slopes this frame.
      const left=legs[0],right=legs[1],a=left.footprint,b=right.footprint;
      const pressureA=1-smoothRamp(a.lift/.115),pressureB=1-smoothRamp(b.lift/.115);
      bootShadowContact.set(pressureA,pressureB);
      const sum=pressureA+pressureB;
      const weight=sum>.001?pressureB/sum:.5;
      const shadowX=lerp(a.x,b.x,weight),shadowZ=lerp(a.z,b.z,weight);
      const slopeX=lerp(left.slopeX,right.slopeX,weight),slopeZ=lerp(left.slopeZ,right.slopeZ,weight);
      shadowNormal.set(-slopeX, 1, -slopeZ).normalize();
      avatarShadow.quaternion.setFromUnitVectors(shadowPlaneNormal, shadowNormal);
      const facingX = Math.sin(player.yaw), facingZ = -Math.cos(player.yaw);
      const leanShadow = .08 * drillPoseWeight;
      avatarShadow.position.set(shadowX + facingX * leanShadow, floorAt(shadowX,shadowZ) + 0.026, shadowZ + facingZ * leanShadow);
      avatarShadow.scale.set(1.42 + walkWeight * .08, 1.02 + walkWeight * .1 + drillPoseWeight * .12, 1);
      avatarShadow.material.opacity = 0.18 - walkWeight * .025 + drillPoseWeight * .025;
      if(!cast.visible) return;
      // updateDrill refreshes the avatar subtree after it applies the pose.
      if(drillAssembly.visible) drillAssembly.updateMatrixWorld(true);
      projectSuitPoint(0,torso,0,.03,0);
      projectSuitPoint(1,torso,0,.62,0);
      projectSuitPoint(2,helmet,0,1.055,0);
      projectSuitPoint(3,torso,0,.16,.34);
      projectSuitPoint(4,torso,0,.55,.34);
      projectSuitPoint(5,legs[0].root,0,0,0);
      projectSuitPoint(6,legs[0].joint,0,0,0);
      projectSuitPoint(7,legs[0].boot,0,-.14,.02);
      projectSuitPoint(8,legs[1].root,0,0,0);
      projectSuitPoint(9,legs[1].joint,0,0,0);
      projectSuitPoint(10,legs[1].boot,0,-.14,.02);
      projectSuitPoint(11,leftArm.root,0,0,0);
      projectSuitPoint(12,leftArm.joint,0,0,0);
      projectSuitPoint(13,leftArm.hand,0,0,0);
      projectSuitPoint(14,rightArm.root,0,0,0);
      projectSuitPoint(15,rightArm.joint,0,0,0);
      projectSuitPoint(16,rightArm.hand,0,0,0);
      projectSuitPoint(20,legs[0].boot,0,-.14,-.124);
      projectSuitPoint(21,legs[1].boot,0,-.14,-.124);
      if(drillAssembly.visible && drillTip.visible){
        projectSuitPoint(17,drillAssembly,0,.06,0);
        projectSuitPoint(18,drillAssembly,0,.38,0);
        projectSuitPoint(19,drillTip,0,0,0);
      }else{
        silhouette[17].copy(silhouette[0]);
        silhouette[18].copy(silhouette[0]);
        silhouette[19].copy(silhouette[0]);
      }
      let minX=Infinity,maxX=-Infinity,minZ=Infinity,maxZ=-Infinity;
      for(let i=0;i<silhouette.length;i++){
        const point=silhouette[i];
        minX=Math.min(minX,point.x);maxX=Math.max(maxX,point.x);
        minZ=Math.min(minZ,point.y);maxZ=Math.max(maxZ,point.y);
      }
      // Snap only the receiver grid. The silhouette follows the rig every
      // frame, but a stationary player rarely needs a new vertex upload.
      // Allow a full torso radius, penumbra and half a cell at either end.
      const half=Math.max(maxX-minX,maxZ-minZ)*.5+.37;
      const extent=clamp(Math.ceil(half/(1.9-3.8/24)*8)*.125,1,1.875);
      const cell=3.8*extent/12;
      const x=Math.round((minX+maxX)*.5/cell)*cell;
      const z=Math.round((minZ+maxZ)*.5/cell)*cell;
      const floor=floorAt(x,z);
      if(x!==cast.position.x || z!==cast.position.z || floor!==cast.position.y || extent!==cast.scale.x){
        cast.position.set(x,floor,z);
        cast.scale.set(extent,extent,1);
        cast.material.uniforms.extent.value=extent;
        const vertices=cast.geometry.attributes.position;
        for(let i=0;i<vertices.count;i++)
          vertices.setZ(i,floorAt(x+vertices.getX(i)*extent,z-vertices.getY(i)*extent)-floor+.022);
        vertices.needsUpdate=true;
      }
      for(let i=0;i<silhouette.length;i++){
        silhouette[i].x-=x;
        silhouette[i].y-=z;
      }
    }

    // Footprints belong to the ground. A step moves only the unloaded
    // sole. This also applies while pivoting and widening the drill stance.
    const bootSoleLocal = new T.Vector3(0, -.164, -.058);
    const sole = new T.Vector3();
    let slopeDrop=0,previousFloor;
    for(const leg of legs){
      leg.ankle=new T.Vector3();
      leg.contactRotation=new T.Quaternion();
    }
    const bootNormal = new T.Vector3(), bootRight = new T.Vector3(), bootBack = new T.Vector3();
    const footPitch = new T.Quaternion(), bootHinge = new T.Vector3(1,0,0);
    const bootBasis = new T.Matrix4();
    const parentInverse = new T.Quaternion();
    const avatarInverse = new T.Matrix4(), waistInverse = new T.Matrix4();
    const hipTarget = new T.Vector3(), hipBase = new T.Vector3();
    const hipToTarget = new T.Vector3(), hipProbe = new T.Vector3(), hipOrigin = new T.Vector3();
    let lastFootX, lastFootZ, lastFootYaw, stepping = null, lastFoot = 1;
    // Compare the centre with the chord between the toe and heel.
    // A high ridge or a hollow leaves the sole balanced on an edge.
    function roughness(x,z,dx,dz){
      const h=meshHeight(x,z);
      const chord=Math.abs(meshHeight(x+dx,z+dz)+meshHeight(x-dx,z-dz)-2*h);
      if(!remote||!steepFace)return chord;
      const ax=dx-.66*dz,az=dz+.66*dx,bx=dx+.66*dz,bz=dz-.66*dx;
      const ridge=Math.max(Math.abs(meshHeight(x+ax,z+az)+meshHeight(x-ax,z-az)-2*h),
        Math.abs(meshHeight(x+bx,z+bz)+meshHeight(x-bx,z-bz)-2*h));
      return Math.max(chord,.76*ridge)+Math.max(0,avatar.position.y-h-.13);
    }
    function chooseFooting(out,leg){
      if(phase!=='surface'||rampWalk)return;
      const {x,z,yaw}=out;
      if(x===leg.planX&&z===leg.planZ&&yaw===leg.planYaw){
        out.x=leg.stepX;out.z=leg.stepZ;
        return;
      }
      leg.planX=x;leg.planZ=z;leg.planYaw=yaw;
      const ahead=Math.sin(yaw),across=-Math.cos(yaw);
      const hx=.16*ahead,hz=.16*across;
      if(Math.abs(x-shipAt.x)>5||Math.abs(z-shipAt.z)>2){
        const initial=roughness(x,z,hx,hz);
        if(initial>.035){
          const dx=.109*ahead,dz=.109*across;
          const plus=roughness(x+dx,z+dz,hx,hz);
          const minus=roughness(x-dx,z-dz,hx,hz);
          const gain=initial-Math.min(plus,minus);
          const offset=smoothRamp((gain-.008)/.024)*smoothRamp((initial-.035)/.033)
            *clamp((minus-plus)/.018,-1,1);
          out.x+=dx*offset;out.z+=dz*offset;
          // At a strong crease across the width, test a small sideways
          // adjustment as well. Keep the same side of the stance.
          if(initial>.085&&steepFace&&leg===stepping&&leg.footprint.onGrade&&walkForward>0){
            const r=roughness(out.x,out.z,hx,hz);
            const ax=-.055*across,az=.055*ahead;
            const right=roughness(out.x+ax,out.z+az,hx,hz);
            const left=roughness(out.x-ax,out.z-az,hx,hz);
            const side=smoothRamp(walkForward/.65)*smoothRamp((r-Math.min(right,left)-.01)/.04)
              *clamp((left-right)/.035,-1,1)*smoothRamp((initial-.085)/.04);
            out.x+=ax*side;out.z+=az*side;
          }
        }
      }
      leg.stepX=out.x;leg.stepZ=out.z;
    }
    // On a steep face keep the ankles below the hips. The boot's
    // ankle is above its sole along the normal, which points downhill.
    let uphillX=0,uphillZ=0,steepFace=0;
    function footprint(out, leg, x, z, yaw, braced) {
      const side = leg.side * (hipWidth + (braced ? .154 : .012));
      const ahead = -bootSoleLocal.z + (braced ? .045 : 0);
      const c = Math.cos(yaw), s = Math.sin(yaw);
      out.x = x + c * side + s * ahead + uphillX;
      out.z = z + s * side - c * ahead + uphillZ;
      out.yaw = yaw;
    }
    function placeFeet(dt, braced) {
      const {x,z,yaw} = player;
      if(x!==lastFootX||z!==lastFootZ){
        uphillX=uphillZ=steepFace=0;
        if(phase==='surface'&&remote&&!rampWalk&&
           (Math.abs(x-shipAt.x)>5||Math.abs(z-shipAt.z)>2)){
          const gx=(floorAt(x+.21,z)-floorAt(x-.21,z))/.42;
          const gz=(floorAt(x,z+.21)-floorAt(x,z-.21))/.42;
          const grade=Math.sqrt(gx*gx+gz*gz);
          steepFace=smoothRamp((grade-.38)/.55);
          const offset=.19*steepFace/Math.sqrt(1+grade*grade);
          uphillX=gx*offset;uphillZ=gz*offset;
        }
      }
      if (lastFootX === undefined || Math.hypot(x-lastFootX,z-lastFootZ) > .65) {
        previousFloor=undefined;
        slopeDrop=0;
        stepping = null;
        for (const leg of legs) {
          leg.footprint = {goal:{}, lift:0};
          footprint(leg.footprint, leg, x, z, yaw, false);
          leg.bendReady=false;
          if(!remote)leg.motionBend=0;
          leg.planX=undefined;
          chooseFooting(leg.footprint,leg);
        }
        lastFootX=x; lastFootZ=z; lastFootYaw=yaw;
      }
      const dx=x-lastFootX, dz=z-lastFootZ, turn=wrapAngle(yaw-lastFootYaw);
      lastFootX=x; lastFootZ=z; lastFootYaw=yaw;
      const moved=Math.hypot(dx,dz), moving=moved>.0001;
      const rate=1/Math.max(dt,1/240), speed=moved*rate;
      const turning=Math.abs(turn)*rate>.06;
      const lateral=dx*Math.cos(yaw)+dz*Math.sin(yaw);
      const shuffle=moving&&Math.abs(lateral)>.54*moved;
      // Lengthen the loaded stance on straight walks. Keep steps short
      // for changes of direction and lateral travel near the rails.
      const surface=phase==='surface';
      const cruise=shuffle?sidePace:surface?surfacePace:1.47;
      const straight=1-smoothRamp((Math.abs(turn)*rate-.35)/1.1);
      // A fixed long stride outruns the trailing shin on a steep face.
      // Use the existing terrain probes. Shorten the step along the grade.
      const gx=((legs[0].slopeX||0)+(legs[1].slopeX||0))*.5;
      const gz=((legs[0].slopeZ||0)+(legs[1].slopeZ||0))*.5;
      const grade=surface&&moving?Math.abs(gx*dx+gz*dz)/moved:0;
      const steep=smoothRamp((grade-.12)/.29);
      const stride=shuffle?.161:surface?lerp(.47,.76,straight)*(1-.32*steep-.21*steepFace):lerp(.294,.48,straight);
      const interval=stride/cruise;
      if(!stepping){
        let best=0;
        const outside=legs[1].footprint, inside=legs[0].footprint;
        const width=(outside.x-inside.x)*Math.cos(yaw)+(outside.z-inside.z)*Math.sin(yaw);
        for(const leg of legs){
          const f=leg.footprint, goal=f.goal;
          footprint(goal,leg,x,z,yaw,braced&&!moving);
          if(!braced&&!moving)chooseFooting(goal,leg);
          const gap=Math.hypot(goal.x-f.x,goal.z-f.z);
          const angle=Math.abs(wrapAngle(goal.yaw-f.yaw));
          const error=gap+.14*angle;
          if(error<(turning?.032:.009)&&!moving)continue;
          // Alternate the support leg. If motion reverses, first move
          // whichever boot is further from its comfortable reach.
          const behind=moving?((goal.x-f.x)*dx+(goal.z-f.z)*dz)/moved:0;
          const score=error+behind+(leg.side!==lastFoot?.068:0)
            +(shuffle&&((leg.side*lateral>0)===(width<.445))?1:0);
          if(score>best){stepping=leg;best=score;}
        }
        if(stepping){
          const f=stepping.footprint, support=legs[stepping.side<0?1:0].footprint;
          f.startX=f.x;f.startZ=f.z;f.startYaw=f.yaw;f.t=0;
          // Keep the softer swing arc for straight, unbraced travel.
          f.ordinary=surface&&!braced&&moving&&!shuffle&&!turning&&Math.abs(walkForward)>.55;
          const trailing=(support.x-x)*dx+(support.z-z)*dz+stepping.side*hipWidth*lateral;
          const lead=moving?trailing/moved+bootSoleLocal.z*walkForward:0;
          // At rest the support foot starts under the hip. Make the
          // first step shorter than a stride at cruising speed.
          f.duration=shuffle?interval:moving?clamp((stride*.57+lead)/cruise,.082,interval):braced?.126:turning?.29:.19;
          f.height=shuffle?.068:moving?.115:braced?.054:.066;
          // A short recovery step must not lift as high as a full stride.
          f.toeOff=0;
          if(surface&&moving){
            // Lower the arc of short recovery steps on Mars.
            f.height=Math.min(f.height,(remote?.48:.36)*f.duration);
            // On rough ground the tread support already carries the boot
            // over the ridge. Set the extra clearance once at toe-off.
            if(remote&&!braced&&!shuffle){
              const grade=Math.max(steep,steepFace);
              f.height*=1-.45*grade;
              // Let a short step clear the lip early. Ease out the
              // extra lift before the knee starts to extend again.
              f.toeOff=.675*grade*smoothRamp((.24-f.duration)/.08);
            }
          }
          lastFoot=stepping.side;
        }
      }
      if(!stepping)return;
      const f=stepping.footprint, goal=f.goal;
      // A rail or a turn can redirect a long step after take-off.
      // Finish the swing before the planted leg reaches full extension.
      const support=legs[stepping.side<0?1:0];
      const anchor=support.footprint;
      footprint(anchor.goal,support,x,z,yaw,false);
      const span=Math.hypot(anchor.x-anchor.goal.x,anchor.z-anchor.goal.z);
      const catchUp=moving?smoothRamp((span-.33+.115*steep)/.15):0;
      // A short recovery step at 30 Hz could start and finish on the
      // same update. Keep at least two airborne poses before touchdown.
      const firstPose=f.t===0;
      const stepTime=Math.min(dt*(1+2*catchUp),f.duration*.45);
      f.t=Math.min(f.t+stepTime,f.duration);
      const u=f.t/f.duration;
      // Predict half a stride past touchdown. Set the target early and
      // fade out corrections near contact so braking cannot drag the toe.
      const leadTime=shuffle?(stepping.side*lateral>0?1.02:0):.43;
      // During a pivot, anticipate a little of the turn. A full walking
      // stride would swing the planted toe too far past the new heading.
      const advance=clamp(f.duration-f.t+(moving?interval*leadTime:.08),0,.32);
      const angle=yaw+clamp(turn*rate*advance,-.48,.48);
      const forecast=moving?Math.min(cruise,speed+advance*6):0;
      const ahead=moving?forecast*advance/moved:0;
      // The boarding route stops inside the transfer tunnel. Do not
      // extrapolate the last step through the closed inner door.
      const tx=rampWalk?.boarding && Math.abs(z-shipAt.z)<.77 && x>shipAt.x
        ? Math.max(rampWalk.path[rampWalk.path.length-1].x,x+dx*ahead) : x+dx*ahead;
      const tz=z+dz*ahead;
      // Shorten the predicted step at a rock before the swing starts.
      // Only adjust the free foot. Never drag the supporting boot.
      goal.x=tx;goal.z=tz;
      if(surface&&moving)walkRocks.resolve(goal,x,z);
      footprint(goal,stepping,goal.x,goal.z,angle,braced&&!moving);
      // On steep ground, select a foothold after limiting leg reach.
      // Keep that choice through the swing, even if the grade changes.
      if(firstPose)f.onGrade=phase==='surface'&&remote&&steepFace>0&&!braced&&moving;
      if(firstPose)f.edgeStep=phase==='surface'&&remote&&steepFace>0&&!braced&&(moving||turning);
      if(!braced&&u<.94&&!f.onGrade)chooseFooting(goal,stepping);
      const steer=firstPose?1:1-Math.exp(-dt*32*(1-smoothRamp((u-.35)/.59)));
      f.endX=lerp(f.endX??goal.x,goal.x,steer);
      f.endZ=lerp(f.endZ??goal.z,goal.z,steer);
      f.endYaw=(f.endYaw??angle)+wrapAngle(angle-(f.endYaw??angle))*steer;
      // A sudden stop can leave the predicted step beyond the leg.
      // Redirect the unloaded foot while its position is still free.
      const home=f.goal;
      footprint(home,stepping,x,z,yaw,false);
      const ox=f.endX-home.x, oz=f.endZ-home.z;
      const extent=Math.hypot(ox,oz);
      // During a sidestep the previous forward prediction can carry the
      // unloaded foot beyond the next support position on a cross-slope.
      const reach=(surface&&shuffle?.255:.455)-steepFace*(shuffle?.065:.222)+forecast*(f.duration-f.t);
      if(extent>reach){
        f.endX=home.x+ox*reach/extent;
        f.endZ=home.z+oz*reach/extent;
      }
      // A downhill foot must stay in reach through the turn.
      if(steepFace&&moving&&!braced){
        const ground=meshHeight(f.endX,f.endZ);
        const adjust=.52*steepFace*smoothRamp((avatar.position.y-ground-.105)/.17);
        if(adjust>0){
          f.endX=lerp(f.endX,home.x,adjust);
          f.endZ=lerp(f.endZ,home.z,adjust);
        }
      }
      // On a steep face use more of the swing to cross the lip.
      // Keep the same cadence if the slope changes under the player.
      if(firstPose)f.slopeBlend=f.onGrade?.6*steepFace:0;
      const blend=lerp(smoothRamp((u-.018)/.964),u,f.slopeBlend);
      // Braking and reversing can move the predicted landing point
      // abruptly. Limit the airborne boot, never the planted one.
      let txFoot=f.endX,tzFoot=f.endZ;
      if(f.onGrade){
        // Stop retargeting before contact. This also avoids repeating
        // the ground probes in the last part of each swing.
        if(u<.88){
          const landing=f.goal;
          landing.x=f.endX;landing.z=f.endZ;landing.yaw=f.endYaw;
          chooseFooting(landing,stepping);
          const amount=firstPose?1:1-Math.exp(-dt*42*(1-smoothRamp((u-.46)/.42)));
          f.footDX=lerp(firstPose?0:f.footDX,landing.x-f.endX,amount);
          f.footDZ=lerp(firstPose?0:f.footDZ,landing.z-f.endZ,amount);
        }
        txFoot+=f.footDX;tzFoot+=f.footDZ;
      }
      // A flat sole cannot wrap around a sharp ridge. Estimate the
      // height change along both terrain axes, then move the target
      // a few centimetres onto one face while the boot is in the air.
      if(f.edgeStep){
        if(u<.94){
          const h=.165,center=meshHeight(txFoot,tzFoot);
          const rx=2*center-meshHeight(txFoot+h,tzFoot)-meshHeight(txFoot-h,tzFoot);
          const rz=2*center-meshHeight(txFoot,tzFoot+h)-meshHeight(txFoot,tzFoot-h);
          const step=1/cellsPerMetre;
          const px=txFoot-step*Math.round(txFoot*cellsPerMetre);
          const pz=tzFoot-step*Math.round(tzFoot*cellsPerMetre);
          // Select one face and keep it through the landing. A small
          // turn must not make the target jump across the ridge.
          if(firstPose||!f.onGrade){f.faceX=0;f.faceZ=0;}
          if(rx>.13&&!f.faceX)f.faceX=Math.sign(px);
          if(rz>.13&&!f.faceZ)f.faceZ=Math.sign(pz);
          const side=.076*smoothRamp((rx-.13)/.075)*f.faceX;
          const front=.076*smoothRamp((rz-.13)/.075)*f.faceZ;
          const gain=firstPose?1:1-Math.exp(-dt*46*(1-smoothRamp((u-.68)/.26)));
          f.edgeX=lerp(firstPose?0:f.edgeX,side,gain);
          f.edgeZ=lerp(firstPose?0:f.edgeZ,front,gain);
        }
        txFoot+=f.edgeX;tzFoot+=f.edgeZ;
      }
      let dxStep=lerp(f.startX,txFoot,blend)-f.x;
      let dzStep=lerp(f.startZ,tzFoot,blend)-f.z;
      const nextYaw=f.startYaw+wrapAngle(f.endYaw-f.startYaw)*blend;
      // Guide the free boot past the support foot before limiting its
      // speed. The bisector keeps the toes apart through a change of yaw.
      if(surface){
        const toeAngle=wrapAngle(nextYaw-anchor.yaw);
        const mid=anchor.yaw+.5*toeAngle;
        const c=Math.cos(mid),s=Math.sin(mid);
        const vx=f.x+dxStep-anchor.x,vz=f.z+dzStep-anchor.z;
        const forward=Math.abs(vz*c-vx*s);
        const width=stepping.side*(vx*c+vz*s);
        // Leave room for both tilted outer shells through the pivot.
        const spread=(remote?.257:.262)+.117*Math.min(.78,Math.abs(toeAngle))+.065*Math.min(.55,Math.abs(gx*c+gz*s));
        // On Mars the slower free boot needs its full lateral
        // clearance until the toe has passed the supporting heel.
        const pass=remote?(forward-.335)/.19:(forward-.38)/.145;
        const clearance=spread*(1-smoothRamp(pass));
        if(width<clearance&&forward<.525){
          const adjust=stepping.side*(clearance-width);
          dxStep+=c*adjust;
          dzStep+=s*adjust;
        }
      }
      const limit=(surface?(remote?8.8:7.25):5.2)*dt;
      const distance=Math.hypot(dxStep,dzStep);
      const scale=distance>limit?limit/distance:1;
      f.x+=dxStep*scale;
      f.z+=dzStep*scale;
      f.yaw=nextYaw;
      // Ease vertical speed to zero at toe-off and touchdown on a
      // straight walking step. Other motions keep their original arc.
      f.lift=f.height*Math.sin(Math.PI*(f.ordinary?smoothRamp(u):u));
      if(f.toeOff)f.lift*=1+f.toeOff*(1-smoothRamp((u-.25)/.35));
      if(u>=1){
        f.lift=0;
        // Use the planted footprint. Turning in place can also move a boot.
        const span=Math.hypot(f.x-f.startX,f.z-f.startZ);
        if(surface&&!braced&&span>.045)suit?.step(stepping.side,Math.min(1,.24+.68*span));
        if(bootTrail&&surface&&!braced&&moving&&span>.12)f.imprint=span;
        stepping=null;
      }
    }
    // The tread is a strip of planar trapezoids. Its gap above each
    // terrain triangle varies linearly. Check the corners, edge crossings
    // and terrain vertices inside the strip, including under a raised heel.
    const treadLocal=[],treadWorld=[];
    for(let row=0;row<15;row++){
      // The bottom edges are the first and last side vertices in each
      // 25-vertex ring of bootShell. The duplicated centre is collinear.
      for(const side of [1,23]){
        treadLocal.push(new T.Vector3().fromBufferAttribute(overboot.attributes.position,25*row+side).sub(bootSoleLocal));
        treadWorld.push(new T.Vector3());
      }
    }
    const cellsPerMetre=terrainSegments/terrainSize;
    function makeTreadSurface(capacity) {
      if (!Number.isInteger(capacity) || capacity < 1) {
        throw new RangeError('tread capacity must be a positive integer');
      }

      const treadWidth = 0.204;
      const treadLength = 0.362;
      const surfaceLift = 0.001;
      // A projected tread spans less than one terrain cell in either axis.
      // It can cross four cells. Each of the eight terrain triangles can
      // clip to at most seven corners, which needs five output triangles.
      const trianglesPerSlot = 40;
      const verticesPerSlot = trianglesPerSlot * 3;
      const totalVertices = capacity * verticesPerSlot;
      const geo = geometry(new T.BufferGeometry());
      const position = new T.BufferAttribute(new Float32Array(totalVertices * 3), 3);
      const uv = new T.BufferAttribute(new Float32Array(totalVertices * 2), 2);
      const pressureAttr = new T.BufferAttribute(new Float32Array(totalVertices), 1);
      position.setUsage(T.DynamicDrawUsage);
      uv.setUsage(T.DynamicDrawUsage);
      pressureAttr.setUsage(T.DynamicDrawUsage);
      geo.setAttribute('position', position);
      geo.setAttribute('uv', uv);
      geo.setAttribute('pressure', pressureAttr);
      // Calls append slots in order, so the draw range need only grow as
      // far as the latest visible vertex.
      let drawEnd = 0;
      geo.setDrawRange(0, drawEnd);

      // A clipped polygon vertex stores boot UV and terrain height.
      const clipA = new Float64Array(21);
      const clipB = new Float64Array(21);
      const samePointEpsilon = 1e-12;

      function appendClipPoint(dst, count, u, v, y) {
        if (count) {
          const last = (count - 1) * 3;
          if (Math.abs(dst[last] - u) <= samePointEpsilon
            && Math.abs(dst[last + 1] - v) <= samePointEpsilon) return count;
        }
        const at = count * 3;
        dst[at] = u;
        dst[at + 1] = v;
        dst[at + 2] = y;
        return count + 1;
      }

      function clipPolygon(src, count, dst, axis, bound, keepGreater) {
        let out = 0;
        for (let i = 0, prev = count - 1; i < count; prev = i++) {
          const a = prev * 3, b = i * 3;
          const au = src[a], av = src[a + 1], ay = src[a + 2];
          const bu = src[b], bv = src[b + 1], by = src[b + 2];
          const ca = src[a + axis], cb = src[b + axis];
          const aInside = keepGreater ? ca >= bound : ca <= bound;
          const bInside = keepGreater ? cb >= bound : cb <= bound;
          if (aInside !== bInside) {
            const t = (bound - ca) / (cb - ca);
            // Endpoint intersections are also emitted as the in-bound
            // endpoint below. Skip them here to avoid duplicate corners.
            if (t > samePointEpsilon && t < 1 - samePointEpsilon) {
              out = appendClipPoint(dst, out,
                au + (bu - au) * t,
                av + (bv - av) * t,
                ay + (by - ay) * t);
            }
          }
          if (bInside) out = appendClipPoint(dst, out, bu, bv, by);
        }
        if (out > 1) {
          const first = 0, last = (out - 1) * 3;
          if (Math.abs(dst[first] - dst[last]) <= samePointEpsilon
            && Math.abs(dst[first + 1] - dst[last + 1]) <= samePointEpsilon) out--;
        }
        return out;
      }

      function stamp(slot, x, z, right, back, pressure) {
        if (!Number.isInteger(slot) || slot < 0 || slot >= capacity) {
          throw new RangeError('tread slot is outside its capacity');
        }
        if (!Number.isFinite(x) || !Number.isFinite(z)) {
          throw new RangeError('tread centre must use finite metre values');
        }

        const firstVertex = slot * verticesPerSlot;
        const firstPosition = firstVertex * 3;
        const firstUv = firstVertex * 2;
        position.array.fill(0, firstPosition, firstPosition + verticesPerSlot * 3);
        uv.array.fill(0, firstUv, firstUv + verticesPerSlot * 2);
        pressureAttr.array.fill(0, firstVertex, firstVertex + verticesPerSlot);

        // right and back are unit tangent vectors. Their x/z components
        // define the slope-corrected horizontal tread rectangle.
        const rx = right.x, rz = right.z, bx = back.x, bz = back.z;
        const det = rx * bz - bx * rz;
        if (!Number.isFinite(det) || Math.abs(det) < 1e-8) {
          throw new RangeError('tread tangent axes have no stable horizontal projection');
        }
        const pressureValue = pressure;
        const halfWidth = treadWidth * 0.5, halfLength = treadLength * 0.5;
        let minX = Infinity, maxX = -Infinity, minZ = Infinity, maxZ = -Infinity;
        for (let sw = -1; sw <= 1; sw += 2) {
          for (let sl = -1; sl <= 1; sl += 2) {
            const cornerX = x + rx * halfWidth * sw + bx * halfLength * sl;
            const cornerZ = z + rz * halfWidth * sw + bz * halfLength * sl;
            minX = Math.min(minX, cornerX); maxX = Math.max(maxX, cornerX);
            minZ = Math.min(minZ, cornerZ); maxZ = Math.max(maxZ, cornerZ);
          }
        }

        let written = 0;
        const halfTerrain = terrainSize * 0.5;
        if (maxX >= -halfTerrain && minX <= halfTerrain
          && maxZ >= -halfTerrain && minZ <= halfTerrain) {
          const ix0 = Math.max(0, Math.floor((minX + halfTerrain) * cellsPerMetre));
          const ix1 = Math.min(terrainSegments - 1, Math.floor((maxX + halfTerrain) * cellsPerMetre));
          const iz0 = Math.max(0, Math.floor((minZ + halfTerrain) * cellsPerMetre));
          const iz1 = Math.min(terrainSegments - 1, Math.floor((maxZ + halfTerrain) * cellsPerMetre));

          function emitTerrainTriangle(i0, i1, i2) {
            let count = 3;
            const p0 = i0 * 3, p1 = i1 * 3, p2 = i2 * 3;
            for (let i = 0; i < 3; i++) {
              const p = i === 0 ? p0 : i === 1 ? p1 : p2;
              const dx = terrainPos[p] - x, dz = terrainPos[p + 2] - z;
              const alongRight = (dx * bz - bx * dz) / det;
              const alongBack = (rx * dz - dx * rz) / det;
              const at = i * 3;
              clipA[at] = alongRight / treadWidth + 0.5;
              clipA[at + 1] = alongBack / treadLength + 0.5;
              clipA[at + 2] = terrainPos[p + 1];
            }

            let src = clipA, dst = clipB, swap;
            count = clipPolygon(src, count, dst, 0, 0, true); swap = src; src = dst; dst = swap;
            if (count < 3) return;
            count = clipPolygon(src, count, dst, 0, 1, false); swap = src; src = dst; dst = swap;
            if (count < 3) return;
            count = clipPolygon(src, count, dst, 1, 0, true); swap = src; src = dst; dst = swap;
            if (count < 3) return;
            count = clipPolygon(src, count, dst, 1, 1, false); swap = src; src = dst; dst = swap;
            if (count < 3) return;

            let twiceArea = 0;
            for (let i = 0; i < count; i++) {
              const a = i * 3, b = ((i + 1) % count) * 3;
              twiceArea += src[a] * src[b + 1] - src[b] * src[a + 1];
            }
            if (twiceArea === 0) return;

            for (let i = 1; i < count - 1; i++) {
              if (written + 3 > verticesPerSlot) {
                throw new RangeError('tread clipping exceeded its fixed slot budget');
              }
              for (let j = 0; j < 3; j++) {
                const q = j === 0 ? 0 : j === 1 ? i * 3 : (i + 1) * 3;
                const u = Math.max(0, Math.min(1, src[q]));
                const v = Math.max(0, Math.min(1, src[q + 1]));
                const outVertex = firstVertex + written++;
                const outPosition = outVertex * 3;
                position.array[outPosition] = x + rx * ((u - 0.5) * treadWidth)
                  + bx * ((v - 0.5) * treadLength);
                position.array[outPosition + 1] = src[q + 2] + surfaceLift;
                position.array[outPosition + 2] = z + rz * ((u - 0.5) * treadWidth)
                  + bz * ((v - 0.5) * treadLength);
                const outUv = outVertex * 2;
                uv.array[outUv] = u;
                uv.array[outUv + 1] = v;
                pressureAttr.array[outVertex] = pressureValue;
              }
            }
          }

          if (ix0 <= ix1 && iz0 <= iz1) {
            for (let iz = iz0; iz <= iz1; iz++) {
              for (let ix = ix0; ix <= ix1; ix++) {
                const a = iz * stride + ix, b = a + 1, c = a + stride, d = c + 1;
                // Keep the exact (a,c,b) / (b,c,d) terrain diagonal and
                // upward winding used to build terrainIndices.
                emitTerrainTriangle(a, c, b);
                emitTerrainTriangle(b, c, d);
              }
            }
          }
        }

        // Keep pending ranges from other slots stamped before the next draw.
        position.addUpdateRange(firstPosition, verticesPerSlot * 3);
        uv.addUpdateRange(firstUv, verticesPerSlot * 2);
        pressureAttr.addUpdateRange(firstVertex, verticesPerSlot);
        position.needsUpdate = true;
        uv.needsUpdate = true;
        pressureAttr.needsUpdate = true;
        drawEnd = Math.max(drawEnd, firstVertex + written);
        geo.setDrawRange(0, drawEnd);
        return written / 3;
      }

      return { geo, stamp };
    }
    // Temporary impressions in the dust at the two Mars sites. These are
    // visual clues only. The ship bearing remains valid beyond the trail.
    function makeBootTrail(){
      const capacity=40;
      const surface=makeTreadSurface(capacity);
      const centre=new Float32Array(capacity*2);
      const latest={value:0};
      const ink=material(new T.ShaderMaterial({
        transparent:true,depthWrite:false,polygonOffset:true,polygonOffsetFactor:-1,polygonOffsetUnits:-1,
        uniforms:{latest,capacity:{value:capacity}},
        vertexShader:`attribute float pressure;
          uniform float latest,capacity;
          varying vec2 sole;
          varying float weight;
          void main(){
            vec4 view=modelViewMatrix*vec4(position,1.);
            float age=mod(latest-floor(pressure)+capacity,capacity);
            weight=fract(pressure)*(1.-smoothstep(capacity-9.,capacity,age))*(1.-smoothstep(12.,23.,-view.z));
            sole=uv;
            gl_Position=projectionMatrix*view;
          }`,
        fragmentShader:`varying vec2 sole;
          varying float weight;
          void main(){
            // Rounded forefoot and heel, recessed arch, split chevron lugs.
            vec2 p=(sole-.5)*vec2(1.12,2.);
            float x=abs(p.x);
            float aa=clamp(.6*fwidth(p.y)+.32*fwidth(p.x),.012,.22);
            float arch=smoothstep(.02,.43,p.y)*(1.-smoothstep(.45,.74,p.y));
            float w=.477-.113*arch-.057*smoothstep(.42,.8,p.y);
            vec2 d=abs(vec2(p.x,p.y-.023))-vec2(w-.265,.93-.265);
            float edge=length(max(d,0.))+min(max(d.x,d.y),0.)-.265;
            float body=1.-smoothstep(-aa,aa,edge);
            float teeth=abs(fract((p.y-.37*x)*4.15)-.5);
            float tread=(1.-smoothstep(.21-aa,.23+aa,teeth))*smoothstep(.005,.05+aa,x);
            float compression=body*(.24+.28*tread)*(1.-.54*arch);
            float lip=(1.-smoothstep(.015,.054+aa,abs(edge-.034)))*.19;
            float alpha=compression+lip;
            vec3 tint=mix(vec3(.105,.052,.034),vec3(.97,.72,.47),lip/max(alpha,.001));
            gl_FragColor=vec4(tint,alpha*weight);
          }`
      }));
      const marks=mesh(scene,surface.geo,ink);
      marks.frustumCulled=false;
      marks.visible=false;
      marks.renderOrder=-2;
      let cursor=0,count=0;
      function plant(x,z,right,back,span){
        const run=x-shipAt.x;
        if(run>.48&&run<4.56&&Math.abs(z-shipAt.z)<1.04)return;
        // Do not darken one spot each time the player turns or shuffles.
        for(let i=0;i<count;i++){
          const dx=x-centre[i*2],dz=z-centre[i*2+1];
          if(dx*dx+dz*dz<.0225)return;
        }
        const load=.58+.37*Math.min(1,span/1.15);
        surface.stamp(cursor,x,z,right,back,cursor+load);
        centre[cursor*2]=x;centre[cursor*2+1]=z;
        latest.value=cursor;
        cursor=(cursor+1)%capacity;
        count=Math.min(count+1,capacity);
        marks.visible=true;
      }
      return {plant,marks};
    }
    const bootTrail=remote?null:makeBootTrail();
    function crossingHeight(a,b,u,v,top){
      // The edge is shorter than one cell in all three grid directions.
      const line=Math.floor(Math.min(u,v))+1;
      if(line>=Math.max(u,v))return top;
      const t=(line-u)/(v-u);
      return Math.max(top,meshHeight(lerp(a.x,b.x,t),lerp(a.z,b.z,t))-lerp(a.y,b.y,t));
    }
    function treadEdge(a,b,top){
      const k=cellsPerMetre;
      top=crossingHeight(a,b,a.x*k,b.x*k,top);
      top=crossingHeight(a,b,a.z*k,b.z*k,top);
      return crossingHeight(a,b,(a.x+a.z)*k,(b.x+b.z)*k,top);
    }
    function terrainSupport(x,z,pitch){
      let top=-Infinity;
      // The terrain grid is centred at zero. At most one grid vertex
      // fits under a boot. Only test for it inside the enclosing circle.
      const k=cellsPerMetre,gx=Math.round(x*k)/k,gz=Math.round(z*k)/k;
      const nearCorner=(x-gx)**2+(z-gz)**2<.05;
      for(let i=0;i<treadLocal.length;i+=2){
        const a=treadWorld[i].copy(treadLocal[i]).applyQuaternion(pitch);
        const b=treadWorld[i+1].copy(treadLocal[i+1]).applyQuaternion(pitch);
        a.x+=x;a.z+=z;b.x+=x;b.z+=z;
        top=Math.max(top,meshHeight(a.x,a.z)-a.y,meshHeight(b.x,b.z)-b.y);
        top=treadEdge(a,b,top);
        if(!i)continue;
        const c=treadWorld[i-2],d=treadWorld[i-1];
        top=treadEdge(a,c,top);
        top=treadEdge(b,d,top);
        if(nearCorner){
          // a → b and c → d are parallel but can have different lengths.
          const ux=b.x-a.x,uz=b.z-a.z,vx=c.x-a.x,vz=c.z-a.z;
          const det=ux*vz-uz*vx;
          const along=((gx-a.x)*vz-(gz-a.z)*vx)/det;
          const across=(ux*(gz-a.z)-uz*(gx-a.x))/det;
          if(across>=0&&across<=1&&along>=0&&along<=lerp(1,treadLocal[i-2].x/treadLocal[i].x,across)){
            top=Math.max(top,meshHeight(gx,gz)-a.y-(b.y-a.y)*along-(c.y-a.y)*across);
          }
        }
      }
      return top+.0007;
    }
    const soleEdge=new T.Vector3();
    const rampSoleChecks=new Uint16Array([1,23,51,73,126,148,175,226,248,301,323,351,373]);
    function groundUnderBoot(f,x,z,pitch,ground){
      const onRampWalk=!!rampWalk&&Math.abs(z-shipAt.z)<.77;
      // Preserve the separate sill and ramp contact path at the hatch.
      if(!onRampWalk&&x-shipAt.x>.48&&x-shipAt.x<4.56&&Math.abs(z-shipAt.z)<1.04)return ground;
      if(f.lift===0&&f.lockX===x&&f.lockZ===z&&f.lockYaw===f.yaw&&f.lockRamp===onRampWalk)
        return f.lockGround;
      let top=ground;
      if(!onRampWalk)top=terrainSupport(x,z,pitch);
      else if(f.lift<.065){
        // At the hatch seam the slope under the ankle can differ from
        // the slope at the last tread. Ease out the centre allowance here.
        // The heel and toe probes below still set a hard lower bound.
        const sill=1-smoothRamp((Math.abs(x-shipAt.x-2.07)-.25)/.11);
        top-=.012*sill*(1-smoothRamp(f.lift/.065));
        const points=overboot.attributes.position;
        for(let i=0;i<rampSoleChecks.length;i++){
          const q=soleEdge.fromBufferAttribute(points,rampSoleChecks[i]).sub(bootSoleLocal).applyQuaternion(pitch);
          top=Math.max(top,floorAt(x+q.x,z+q.z)-q.y+.0015);
        }
      }
      if(f.lift===0){
        f.lockX=x; f.lockZ=z; f.lockYaw=f.yaw;
        f.lockGround=top;f.lockRamp=onRampWalk;
      }
      return top;
    }
    // Resolve both contacts before the pelvis, jacket and tool take
    // their poses. Each foot keeps its own world-space target.
    function sampleBootContacts(braced){
      for(const leg of legs){
        const f=leg.footprint, x=f.x, z=f.z;
        const ankle=leg.ankle,bootWorldRotation=leg.contactRotation;
        const h=.14;
        // A planted foot stays on the same immutable terrain triangles.
        // Read the slope and height again only when the footprint moves.
        if(x!==leg.groundX||z!==leg.groundZ){
          leg.groundX=x; leg.groundZ=z;
          leg.slopeX=(floorAt(x+h,z)-floorAt(x-h,z))/(2*h);
          leg.slopeZ=(floorAt(x,z+h)-floorAt(x,z-h))/(2*h);
          leg.groundY=floorAt(x,z);
        }
        let sx=leg.slopeX,sz=leg.slopeZ;
        // On broken slopes, compare the heights at opposite edges of
        // the tread. The support test below still covers every triangle.
        if(remote&&phase==='surface'&&!rampWalk&&(Math.abs(x-shipAt.x)>5||Math.abs(z-shipAt.z)>2)){
          if(f.soleX!==x||f.soleZ!==z||f.soleYaw!==f.yaw){
            const c=Math.cos(f.yaw),s=Math.sin(f.yaw);
            const side=sx*c+sz*s,back=-sx*s+sz*c;
            const w=.084/Math.sqrt(1+side*side),l=.149/Math.sqrt(1+back*back);
            const ax=w*c-l*s,az=w*s+l*c,bx=w*c+l*s,bz=w*s-l*c;
            const a=meshHeight(x+ax,z+az)-meshHeight(x-ax,z-az);
            const b=meshHeight(x+bx,z+bz)-meshHeight(x-bx,z-bz);
            const cross=(a+b)/(4*w),along=(a-b)/(4*l);
            f.fitX=lerp(sx,cross*c-along*s,.77);
            f.fitZ=lerp(sz,cross*s+along*c,.77);
            f.soleX=x;f.soleZ=z;f.soleYaw=f.yaw;
          }
          sx=f.fitX;sz=f.fitZ;
        }
        bootNormal.set(-sx,1,-sz).normalize();
        bootRight.set(Math.cos(f.yaw),0,Math.sin(f.yaw));
        bootRight.addScaledVector(bootNormal,-bootRight.dot(bootNormal)).normalize();
        bootBack.crossVectors(bootRight,bootNormal).normalize();
        bootBasis.makeBasis(bootRight,bootNormal,bootBack);
        bootWorldRotation.setFromRotationMatrix(bootBasis);
        // Roll from toe-off to heel approach only while unloaded. The
        // lift envelope returns the tread to the sampled slope at contact.
        if(f.lift>0){
          const travel=(f.endX-f.startX)*Math.sin(f.yaw)-(f.endZ-f.startZ)*Math.cos(f.yaw);
          const roll=-3.25*f.lift*Math.cos(Math.PI*f.t/f.duration)*clamp(travel/.47,-1,1)
            +(f.ordinary ? .56*f.lift : 0);
          bootWorldRotation.multiply(footPitch.setFromAxisAngle(bootHinge,roll));
        }
        leg.lift=f.lift;
        leg.plant=braced&&f.lift===0?1:0;
        // Leave clearance on broken ground. On the straight ramp the
        // tread strips share one plane. Blend across the two hinges.
        const run=x-shipAt.x;
        const strip=rampWalk&&Math.abs(z-shipAt.z)<.77
          ?smoothRamp((run-2.07-h)/.16)*smoothRamp((4.15-run-h)/.16):0;
        const rampContact=rampWalk&&Math.abs(z-shipAt.z)<.77&&Math.abs(run-2.07)<.22 ? .004 : .006;
        const soleY=leg.groundY+rampContact-.0055*strip;
        const support=groundUnderBoot(f,x,z,bootWorldRotation,soleY);
        if(f.imprint){
          bootTrail.plant(x,z,bootRight,bootBack,f.imprint);
          f.imprint=0;
        }
        // Fade the swing allowance out at contact and let the actual
        // heel or toe set the minimum height, even on a sharp ridge.
        const swing=rampWalk?soleY:lerp(support,soleY,smoothRamp(leg.lift/.035));
        sole.set(x,leg.lift===0?support:Math.max(swing+leg.lift,support),z);
        ankle.copy(bootSoleLocal).applyQuaternion(bootWorldRotation).negate().add(sole);
      }
    }
    // The lower ankle limits how high the waist can travel. Reserve
    // room for the hip in the seal and recover gradually after a ledge.
    function followSlope(dt,rise,pose,feed,transfer){
      if(phase!=='surface'){slopeDrop=0;return 0;}
      const c=Math.cos(player.yaw),s=Math.sin(player.yaw);
      // Stand a little taller over a high foot. Relax the crouch
      // gradually, without extending the lower leg out of reach.
      const high=Math.max(legs[0].ankle.y,legs[1].ankle.y)-avatar.position.y;
      const recover=steepFace*smoothRamp((high-.50)/.16);
      const lift=.042*recover;
      let drop=Math.min(.062*(steepFace-recover)-lift,slopeDrop+dt*.20);
      for(const leg of legs){
        const x=leg.ankle.x-player.x,z=leg.ankle.z-player.z;
        const y=leg.ankle.y-avatar.position.y;
        const side=leg.side*hipWidth+waistSeal.position.x;
        const lateral=x*c+z*s-side,forward=x*s-z*c;
        const load=pose*(.026+.016*feed+leg.side*.009*transfer);
        const height=hipHeight+clamp(y-.17-leg.lift,-.031,.031)+rise-load;
        const reach=-leg.joint.position.y-leg.boot.userData.restY+.119;
        const room=reach*reach-lateral*lateral-forward*forward;
        drop=Math.max(drop,height-y-Math.sqrt(Math.max(.09,room)));
      }
      // Ease the body down before the lower foot takes the load.
      // Check the final target once the turning foot is clear of the ground.
      const rising=previousFloor===undefined?0:avatar.position.y-previousFloor;
      const uphill=smoothRamp(rising/Math.max(.0001,dt*1.4));
      previousFloor=avatar.position.y;
      if(uphill&&stepping?.footprint.onGrade){
        const f=stepping.footprint;
        const u=f.t/f.duration;
        if(u>.18){
          const h=meshHeight(f.endX+f.footDX+f.edgeX,f.endZ+f.footDZ+f.edgeZ);
          // Include the uphill travel left in the swing. Lower the
          // pelvis before the downhill ankle runs out of reach.
          const rate=clamp(rising/Math.max(.0001,dt),0,2.4);
          const riseAhead=rate*Math.min(.08,f.duration-f.t);
          const fall=clamp(avatar.position.y+riseAhead-h-.028,0,.24);
          drop=Math.max(drop,Math.min(slopeDrop+dt*1.86,uphill*fall*smoothRamp((u-.18)/.42)));
        }
      }
      slopeDrop=Math.max(drop,(slopeDrop+lift)*Math.exp(-dt*6)-lift);
      return slopeDrop;
    }
    function updateBootContact(dt,braced,pose,feed,transfer,duck,hipRise) {
      avatar.updateMatrixWorld(true);
      avatarInverse.copy(avatar.matrixWorld).invert();
      waistInverse.copy(waistSeal.matrixWorld).invert();
      // Carry knee flexion through a direction change or the last step.
      const bendBlend=remote?0:1-Math.exp(-dt*8);
      const hipX=hipWidth*Math.cos(pelvisYaw),hipZ=-hipWidth*Math.sin(pelvisYaw);
      for(const leg of legs){
        const boot=leg.boot,ankle=leg.ankle,bootWorldRotation=leg.contactRotation;
        // Keep the hip near its normal point. If the ankle exceeds the
        // fixed leg reach, move the hip toward that foot inside the waist seal.
        const kneeLoad=pose*(.026+.016*feed+leg.side*.009*transfer)+.052*duck;
        const a=-leg.joint.position.y,b=-boot.userData.restY;
        const minReach=Math.abs(a-b)+.0001,maxReach=a+b-.0002;
        hipTarget.copy(ankle).applyMatrix4(avatarInverse);
        // Subtract the swing height so a lifted foot still bends the knee.
        // Leave room for the hip to rise as the foot meets the ramp.
        const terrainLift=clamp(hipTarget.y-.17-leg.lift,-.031,.031);
        leg.root.position.set(leg.side*hipX+waistSeal.position.x,
          hipHeight+terrainLift-kneeLoad+hipRise+leg.side*hipX*waistSeal.rotation.z,leg.side*hipZ);
        hipBase.copy(leg.root.position);
        hipToTarget.subVectors(hipTarget,hipBase);
        const targetDistance=hipToTarget.length();
        // Approach full extension gradually. A hard clamp near a straight
        // knee turns a few millimetres of ankle motion into a visible snap.
        const active=phase==='surface'&&!braced;
        const flexKnee=active&&!rampWalk;
        // Keep more bend in reserve while walking. Fade back to the
        // original standing pose as the last step settles.
        // Mars uses the original rest pose and adds bend as the
        // astronaut takes a stride. Keep the existing low-gravity gait.
        let motionBend=0;
        if(!remote){
          motionBend=leg.motionBend||0;
          const motionTarget=flexKnee?Math.max(walkWeight,stepping ? (stepping===leg ? .62 : .45) : 0):0;
          motionBend+=(motionTarget-motionBend)*bendBlend;
          leg.motionBend=motionBend;
        }
        // Unload the knee when stationary, while retaining flex on a slope.
        const standFlex=.026+.088*steepFace;
        const reserve=remote?standFlex+(.242+.09*steepFace-standFlex)*walkWeight:
          .035+.078*walkWeight+(flexKnee ? (.021+.094*smoothRamp(leg.lift/.1))*motionBend : 0);
        const ease=active?(flexKnee?reserve:.035):0;
        const excess=targetDistance-maxReach;
        let shift=excess>=ease?excess:excess>-ease?(excess+ease)*(excess+ease)/(4*ease):0;
        // Smooth the change in hip-to-ankle distance while keeping the
        // ankle fixed. The seal below limits the available hip travel.
        if(flexKnee&&leg.bendReady){
          const prior=leg.priorReach;
          // Start bending at toe-off on a high step. Waiting until the
          // ankle is above the rock can exhaust the hip travel in one frame.
          // Fade this out on an already folded knee or a planted foot.
          const riseSpeed=leg.lift>0?(ankle.y-leg.lastAnkleY)/Math.max(dt,.0001):0;
          const highStep=smoothRamp((riseSpeed-2.2)/3)*smoothRamp((1.75+leg.joint.rotation.x)/.55);
          shift+=clamp((targetDistance-shift-prior)*Math.exp(-dt*27),-.024,.073)+.035*highStep;
          // Limit angular speed while there is room inside the seal.
          // The joint still holds the previous solved angle. Only the
          // limit in the direction of travel needs a cosine.
          const flexing=targetDistance-shift<prior;
          // Let the shin extend as the unloaded foot descends. This
          // spreads the change across the approach to the ground.
          const rate=(remote?5.2:7.2)+(flexing?3*highStep:3*smoothRamp((-riseSpeed-2)/3));
          const limit=clamp(-leg.joint.rotation.x+(flexing?rate:-rate)*dt,0,Math.PI);
          const bound=targetDistance-Math.sqrt(a*a+b*b+2*a*b*Math.cos(limit));
          shift=Math.max(excess,flexing?Math.min(shift,bound):Math.max(shift,bound));
        }
        leg.lastAnkleY=ankle.y;
        leg.bendReady=flexKnee;
        if(shift!==0&&targetDistance>1e-6){
          hipToTarget.multiplyScalar(1/targetDistance);
          hipProbe.copy(hipBase).addScaledVector(hipToTarget,shift)
            .applyMatrix4(avatar.matrixWorld).applyMatrix4(waistInverse);
          const radius2=.985*.985;
          if(hipProbe.lengthSq()>radius2){
            // In seal coordinates the boundary is a sphere. Intersect
            // the travel segment with it once, even for a negative shift.
            hipOrigin.copy(hipBase).applyMatrix4(avatar.matrixWorld).applyMatrix4(waistInverse);
            hipProbe.sub(hipOrigin);
            const a2=hipProbe.lengthSq(),halfB=hipOrigin.dot(hipProbe);
            const c=hipOrigin.lengthSq()-radius2;
            const disc=halfB*halfB-a2*c;
            const fraction=disc>=0&&a2>1e-16?(Math.sqrt(disc)-halfB)/a2:0;
            shift*=clamp(fraction,0,1)*.9999999;
          }
          leg.root.position.copy(hipBase).addScaledVector(hipToTarget,shift);
        }
        const sideways=hipTarget.x-leg.root.position.x;
        const forward=leg.root.position.z-hipTarget.z;
        const drop=leg.root.position.y-hipTarget.y;
        const reach=clamp(Math.hypot(drop,sideways,forward),minReach,maxReach);
        leg.priorReach=reach;
        const hip=Math.acos(clamp((a*a+reach*reach-b*b)/(2*a*reach),-1,1));
        leg.root.rotation.set(hip+Math.atan2(forward,Math.hypot(drop,sideways)),0,Math.atan2(sideways,drop),'ZXY');
        leg.joint.rotation.x=-Math.acos(clamp((reach*reach-a*a-b*b)/(2*a*b),-1,1));
        leg.root.updateMatrixWorld(true);
        boot.parent.getWorldQuaternion(parentInverse).invert();
        boot.quaternion.copy(parentInverse).multiply(bootWorldRotation);
        boot.position.copy(ankle);
        boot.parent.worldToLocal(boot.position);
        leg.fitCollar();
        leg.fitHip();
        boot.updateMatrixWorld(true);
      }
    }
    // The bag rides on the thigh, not the belt. After the boot solve,
    // open the shoulder only while the relaxed glove passes its outer edge.
    const pocketEdge=new T.Vector3(),palmSweep=new T.Vector3();
    function clearPocket(arm,leg,free){
      if(free<=0)return;
      const side=arm.side;
      pocketEdge.set(side*.114,-.211,-.058)
        .applyQuaternion(leg.root.quaternion).add(leg.root.position);
      palmSweep.set(0,-.035,.035).applyMatrix4(arm.glove.matrixWorld).applyMatrix4(avatarInverse);
      const across=(palmSweep.x-pocketEdge.x)*side;
      const depth=Math.abs(palmSweep.z-pocketEdge.z);
      const height=Math.abs(palmSweep.y-pocketEdge.y);
      if(across>=.091||depth>=.19||height>=.24)return;
      // Allow for the rounded finger side and the sweep of the thumb.
      // Taper at both ends of the stroke. The arm pivots at the shoulder.
      const route=(1-smoothRamp((depth-.094)/.096))*(1-smoothRamp((height-.143)/.097));
      const lift=clamp((.091-across)/.51,0,.182);
      const open=lift*route*free*smoothRamp(lift/.018);
      if(open===0)return;
      arm.root.rotation.z+=side*open;
      // The sun and the ground shadow read these three transforms before
      // the renderer traverses the avatar. Leave mesh updates to the draw.
      arm.root.updateWorldMatrix(false,false);
      arm.joint.updateWorldMatrix(false,false);
      arm.hand.updateWorldMatrix(false,false);
    }
    const drillRightHandPoint = new T.Vector3();
    const drillLeftHandPoint = new T.Vector3();
    const drillHandAxis = new T.Vector3();
    const drillGripCenter = new T.Vector3();
    const drillContactPoint = new T.Vector3();
    const drillDirection = new T.Vector3();
    const drillUp = new T.Vector3(0, 1, 0);
    const drillRightAxis = new T.Vector3(1, 0, 0);
    const drillHandAxisLocal = new T.Vector3();
    const wristAxis = new T.Vector3(), wristRotation = new T.Quaternion();
    const wristUp=new T.Vector3(),wristBack=new T.Vector3(),wristBasis=new T.Matrix4();
    // Follow the handle without moving the arm's solved wrist position.
    // Rotate only as the two hands take the load, then unwind on release.
    function closeGrip(amount) {
      for (const arm of arms) {
        const q = arm.hand.quaternion;
        q.identity();
        const hold=arm===rightArm ? smoothRamp((drillDeployWeight-.065)/.15) : amount;
        if (hold <= 0) continue;
        // Transform the grip direction into the unscaled joint frame.
        const e = arm.joint.matrixWorld.elements;
        const a = drillHandAxis;
        wristAxis.set(a.x*e[0] + a.y*e[1] + a.z*e[2],
                      a.x*e[4] + a.y*e[5] + a.z*e[6],
                      a.x*e[8] + a.y*e[9] + a.z*e[10]).normalize();
        // Roll the pressure cuff around the forearm. Project its up
        // direction onto the grip plane for the smallest wrist bend.
        wristBack.set(-wristAxis.z,0,wristAxis.x);
        if(wristBack.lengthSq()>.0001){
          wristBack.normalize();
          wristUp.crossVectors(wristBack,wristAxis);
          wristRotation.setFromRotationMatrix(wristBasis.makeBasis(wristAxis,wristUp,wristBack));
        }else wristRotation.setFromUnitVectors(drillRightAxis,wristAxis);
        q.slerp(wristRotation, hold);
      }
    }
    const drillInverseRotation = new T.Quaternion();
    const drillStowWorldPosition = new T.Vector3();
    const drillStowWorldQuaternion = new T.Quaternion();
    const drillStowAxisWorld = new T.Vector3();
    const drillActiveQuaternion = new T.Quaternion();
    const drillPathControlA = new T.Vector3();
    const drillPathControlB = new T.Vector3();
    const drillPathControlALocal = new T.Vector3(.49, .68, .16);
    const drillPathControlBLocal = new T.Vector3(.75, .90, -.30);
    const drillTetherStart = new T.Vector3();
    const leadGuideA=new T.Vector3(),leadGuideB=new T.Vector3();
    const leadAxis=new T.Vector3(),leadAcross=new T.Vector3(),leadRadial=new T.Vector3();
    const leadCenter=new T.Vector3(),leadTmp=new T.Vector3();
    const drillTetherEnd = new T.Vector3();
    const drillTetherOffset = new T.Vector3(0, .14, 0);
    const drillMotorTarget = new T.Vector3();
    const drillMotorDelta = new T.Vector3();
    const drillTipWorld = new T.Vector3();
    const drillTipTarget = new T.Vector3();
    const drillTipDelta = new T.Vector3();
    const drillTipCandidate = new T.Vector3();
    const drillRackRight = new T.Vector3();
    const drillOrientationRight = new T.Vector3();
    const drillOrientationBack = new T.Vector3();
    const drillOrientationBasis = new T.Matrix4();
    let drillMotorInitialized = false;
    let drillTipWorldInitialized = false;
    // Route the cable outside the elbow. The two control points follow
    // the suit, then fold back as the motor enters its rack. Transport the
    // cross section along the bend without allocating vectors per frame.
    function positionDrillLine(){
      const start=drillTetherSocket.getWorldPosition(drillTetherStart);
      const end=drillTetherEnd.copy(drillTetherOffset).applyQuaternion(drillAssembly.quaternion).add(drillAssembly.position);
      const spread=smoothRamp((start.distanceTo(end)-.11)/.72);
      const a=leadGuideA.set(.46+.42*spread,1.04-.09*spread,.34).applyMatrix4(avatar.matrixWorld);
      const b=leadGuideB.set(.45+.41*spread,.92-.39*spread,.30-1.02*spread).applyMatrix4(avatar.matrixWorld);
      leadAcross.copy(drillUp);
      for(let i=0;i<hoseRings;i++){
        const t=i/(hoseRings-1),u=1-t;
        leadCenter.copy(start).multiplyScalar(u*u*u).addScaledVector(a,3*u*u*t)
          .addScaledVector(b,3*u*t*t).addScaledVector(end,t*t*t);
        leadAxis.subVectors(a,start).multiplyScalar(u*u).addScaledVector(leadTmp.subVectors(b,a),2*u*t)
          .addScaledVector(leadTmp.subVectors(end,b),t*t);
        if(leadAxis.lengthSq()<1e-10)leadAxis.subVectors(end,start);
        leadAxis.normalize();
        leadRadial.crossVectors(leadAxis,leadAcross);
        if(leadRadial.lengthSq()<1e-8){
          leadAcross.copy(Math.abs(leadAxis.y)>.8?drillRightAxis:drillUp);
          leadRadial.crossVectors(leadAxis,leadAcross);
        }
        leadRadial.normalize();
        leadAcross.crossVectors(leadRadial,leadAxis);
        const joint=Math.min(i,hoseRings-1-i);
        const r=joint===0?.019:joint===1?.018:joint===2?.014:joint===3?.012:.009;
        for(let j=0;j<hoseSides;j++){
          const k=i*hoseSides+j;
          leadTmp.copy(leadAcross).multiplyScalar(section[j][0]).addScaledVector(leadRadial,section[j][1]);
          lineNormals.setXYZ(k,leadTmp.x,leadTmp.y,leadTmp.z);
          leadTmp.multiplyScalar(r).add(leadCenter);
          linePoints.setXYZ(k,leadTmp.x,leadTmp.y,leadTmp.z);
        }
      }
      linePoints.needsUpdate=lineNormals.needsUpdate=true;
      drillLine.visible=true;
    }
    function advanceDrillMotor(target, dt) {
      if (!drillMotorInitialized) {
        drillAssembly.position.copy(target);
        drillMotorInitialized = true;
        return;
      }
      drillMotorDelta.copy(target).sub(drillAssembly.position);
      const distance = drillMotorDelta.length();
      const maxStep = dt * 8;
      if (distance <= maxStep) drillAssembly.position.copy(target);
      else if (distance > 0 && maxStep > 0) drillAssembly.position.addScaledVector(drillMotorDelta, maxStep / distance);
    }
    function advanceDrillTip(target, dt, protectGround) {
      if (!drillTipWorldInitialized) {
        drillTipWorld.copy(target);
        drillTipWorldInitialized = true;
        return;
      }
      drillTipDelta.copy(target).sub(drillTipWorld);
      const distance = drillTipDelta.length();
      const maxStep = dt * 10;
      const fraction = distance > maxStep && distance > 0 ? maxStep / distance : 1;
      drillTipCandidate.copy(drillTipWorld).addScaledVector(drillTipDelta, fraction);
      if (protectGround) {
        for (let pass = 0; pass < 3; pass++) {
          const floor = heightAt(drillTipCandidate.x, drillTipCandidate.z) + .012;
          if (drillTipCandidate.y < floor) drillTipCandidate.y = floor;
          const moved = drillTipCandidate.distanceTo(drillTipWorld);
          if (moved <= maxStep + 1e-6) break;
          if (maxStep <= 0) { drillTipCandidate.copy(drillTipWorld); break; }
          drillTipCandidate.lerp(drillTipWorld, 1 - maxStep / moved);
        }
        if (drillTipCandidate.y < heightAt(drillTipCandidate.x, drillTipCandidate.z) + .012) {
          drillTipCandidate.copy(drillTipWorld);
        }
      }
      drillTipWorld.copy(drillTipCandidate);
    }
    function orientDrillAlong(direction) {
      drillOrientationRight.copy(drillRightAxis).applyQuaternion(drillAssembly.quaternion);
      if (drillDeployWeight < .45) {
        // Align the roll with the rack as the barrel returns upright.
        drillOrientationRight.lerp(drillRackRight.copy(drillRightAxis).applyQuaternion(drillStowWorldQuaternion),
          1 - smoothRamp(drillDeployWeight / .45));
      }
      drillOrientationRight.addScaledVector(direction, -drillOrientationRight.dot(direction));
      if (drillOrientationRight.lengthSq() < 1e-6) {
        drillOrientationRight.set(1, 0, 0).applyQuaternion(avatar.quaternion);
        drillOrientationRight.addScaledVector(direction, -drillOrientationRight.dot(direction));
        if (drillOrientationRight.lengthSq() < 1e-6) {
          drillOrientationRight.set(0, 0, 1).applyQuaternion(avatar.quaternion);
          drillOrientationRight.addScaledVector(direction, -drillOrientationRight.dot(direction));
        }
      }
      drillOrientationRight.normalize();
      drillOrientationBack.crossVectors(drillOrientationRight, direction).normalize();
      drillOrientationBasis.makeBasis(drillOrientationRight, direction, drillOrientationBack);
      drillActiveQuaternion.setFromRotationMatrix(drillOrientationBasis);
      if (drillAssembly.quaternion.dot(drillActiveQuaternion) < 0) {
        drillActiveQuaternion.set(-drillActiveQuaternion.x, -drillActiveQuaternion.y, -drillActiveQuaternion.z, -drillActiveQuaternion.w);
      }
    }
    let drillCycle = 0;
    let drillRetractPending = false;
    let suitMotionTime = 0;

    // The right arm follows the carry grip. The left arm approaches
    // along the handle axis as the other end extends. At full reach
    // both hands already match the authored two-arm drilling pose.
    function reachGrip(arm,deployWeight) {
      const carry=arm===rightArm;
      const reachWeight=carry ? smoothRamp(deployWeight/.235) : smoothRamp((deployWeight-.71)/.14);
      if (reachWeight <= 0.00001) return;

      torso.updateWorldMatrix(true, false);
      reachTorsoInverse.copy(torso.matrixWorld).invert();
      arm.hand.getWorldPosition(reachHandWorld);
      reachGoal.copy(reachHandWorld).applyMatrix4(reachTorsoInverse);

      if(carry){
        drillCrossGrip.updateWorldMatrix(true,false);
        reachGripWorld.copy(rightReachGripLocal).applyMatrix4(drillCrossGrip.matrixWorld);
      }else{
        // Stay outboard of the stop until the palm is lined up with it.
        const along=reachDelta.subVectors(reachHandWorld,drillAssembly.position).dot(drillHandAxis);
        reachGripWorld.copy(drillAssembly.position).addScaledVector(drillHandAxis,along);
      }
      reachDelta.copy(reachGripWorld).applyMatrix4(reachTorsoInverse)
        .sub(reachGoal).multiplyScalar(reachWeight).add(reachGoal);
      reachDelta.sub(arm.root.position);

      const upperLength = .34;
      const handY = .355;
      const handZ = .035;
      const lowerLength = Math.hypot(handY, handZ);
      const handAngle = Math.atan2(handZ, handY);
      const minReach = Math.abs(upperLength - lowerLength) + .001;
      const maxReach = upperLength + lowerLength - .001;
      let rawDistance = reachDelta.length();
      if (rawDistance <= 0.000001) return;
      // On a rapid reversal the motor can lag behind the arm. Let
      // the shoulder follow the grip within the padded yoke instead
      // of stretching the elbow or leaving the handle inside the palm.
      if(carry && rawDistance>maxReach-.008){
        const advance=Math.min(.060,rawDistance-maxReach+.008);
        arm.root.position.addScaledVector(reachDelta,advance/rawDistance);
        reachDelta.multiplyScalar(1-advance/rawDistance);
        rawDistance-=advance;
      }
      const distance = clamp(rawDistance, minReach, maxReach);
      if (Math.abs(distance - rawDistance) > 0.000001) {
        reachDelta.multiplyScalar(distance / rawDistance);
      }

      const cosElbow = clamp((distance * distance - upperLength * upperLength - lowerLength * lowerLength)
        / (2 * upperLength * lowerLength), -1, 1);
      const elbowBend = Math.acos(cosElbow);
      const elbowX = elbowBend - handAngle;
      const innerY = -upperLength - handY * Math.cos(elbowX) + handZ * Math.sin(elbowX);
      const innerZ = -handY * Math.sin(elbowX) - handZ * Math.cos(elbowX);
      reachFrom.set(0, innerY, innerZ).applyQuaternion(arm.root.quaternion).normalize();
      reachDirection.copy(reachDelta).normalize();
      arm.joint.rotation.set(elbowX, 0, 0, 'XYZ');
      reachAlign.setFromUnitVectors(reachFrom, reachDirection);
      arm.root.quaternion.premultiply(reachAlign);

      // Rotate about the shoulder-to-glove axis. Keep the elbow outside
      // the motor as it clears the pack without moving the glove.
      const swing = smoothRamp(deployWeight/.195) * (1 - smoothRamp(clamp((deployWeight - .69) / .31, 0, 1)));
      if (carry && swing > 0) {
        const axis = reachDirection;
        const elbow = reachFrom.set(0,-1,0).applyQuaternion(arm.root.quaternion);
        elbow.addScaledVector(axis, -elbow.dot(axis)).normalize();
        const outside = reachGoal.set(1,0.15,0);
        outside.addScaledVector(axis, -outside.dot(axis)).normalize();
        const side = reachDelta.crossVectors(elbow, outside);
        const swivel = Math.atan2(side.dot(axis), elbow.dot(outside));
        reachAlign.setFromAxisAngle(axis, swivel * swing);
        arm.root.quaternion.premultiply(reachAlign);
      }
    }

    function updateDrill(dt) {
      if (!avatar.visible) {
        slopeDrop=0;
        lastFootX=undefined;
        supportShift=armSwing=stepRise=waistSeal.position.x=0;
        freeArm=elbowFollow=wristFollow=settlingKnees=weightRoll=0;
        suitMotionTime = 0;
        pelvisYaw=pelvisPitch=0;
        for(const leg of legs){leg.slopeX=leg.slopeZ=0;leg.groundX=undefined;if(!remote)leg.motionBend=0;}
        waistSeal.rotation.set(0,0,0);
        drillAssembly.visible = false;
        drillTip.visible = false;
        drillLine.visible=false;
        drillPoseWeight = 0;
        scanPoseWeight = 0;
        if (drillDeployWeight) for(const arm of arms)arm.hand.quaternion.identity();
        drillDeployWeight = 0;
        poseYawSample = player.yaw;
        poseYawReady = false;
        torsoPoseYaw = 0;
        helmetPoseYaw = 0;
        helmetPosePitch = 0;
        helmet.rotation.set(0, 0, 0);
        helmet.position.set(0, helmetBase-collarPivot*helmet.scale.y, 0);
        turnLoad = 0;
        drillRetractPending = false;
        drillMotorInitialized = false;
        drillTipWorldInitialized = false;
        return;
      }
      suitMotionTime += dt;
      const target = facingDeposit();
      const canContact = scanned && target.distance <= 4.35 && target.angle <= 0.3 && mined < deposit.total && clay < 3;
      if (drillActive && !canContact) stopDrill();
      let using = drillActive && canContact;
      if (using && !drainOxygen(1.8 * dt)) using = false;
      if (scanActive || scanPoseWeight) {
        const scanRate = scanActive ? 7 : drillActive ? 12 : 8;
        scanPoseWeight += (Number(scanActive) - scanPoseWeight) * (1 - Math.exp(-dt * scanRate));
        if (!scanActive && scanPoseWeight < .001) scanPoseWeight = 0;
      }
      const blend = 1 - Math.exp(-dt * (using ? 8 : 7));
      // Keep the shoulders forward until the tool has cleared the upper arm.
      const hold = smoothRamp(clamp((drillDeployWeight - .18) / .24, 0, 1));
      drillPoseWeight += ((using ? 1 : Math.min(drillPoseWeight, hold)) - drillPoseWeight) * blend;
      if (using) {
        drillDeployWeight = Math.min(1, drillDeployWeight + dt / drawSeconds);
        drillRetractPending = false;
      } else if (drillDeployWeight > 0) {
        drillDeployWeight = Math.max(0, drillDeployWeight - dt / drawSeconds);
        if (drillDeployWeight === 0) {
          drillDeployWeight = .001;
          drillRetractPending = true;
        }
      }
      const pose = drillPoseWeight;
      if (using || pose > 0.01) drillCycle += dt * 10.4;
      else drillCycle = 0;
      const stroke = Math.sin(drillCycle) * pose;
      const feed = 0.5 + 0.5 * Math.sin(drillCycle);
      const transfer = Math.sin(drillCycle * 0.28);

      const gait = walkWeight;
      const breathing = Math.sin(suitMotionTime * 1.12 + .35);
      const idleBase = (1-gait) * (1-Math.max(pose,drillDeployWeight));
      const restLoad = .21*Math.sin(suitMotionTime*.34+.4)
        + .07*Math.sin(suitMotionTime*.17+2);
      const idleGazeYaw = .055*Math.sin(suitMotionTime*.42+.7)
        + .025*Math.sin(suitMotionTime*.19+1.8);
      const idleGazePitch = .012*Math.sin(suitMotionTime*.27+1.1)
        - .006*breathing;
      // Read the two world-space steps once. A foot moving forward drives
      // the opposite arm. The pelvis moves towards the loaded leg. The
      // short filters soften landings when the runner brakes or turns.
      placeFeet(dt,using);
      const leftFoot=legs[0].footprint, rightFoot=legs[1].footprint;
      const headingX=Math.sin(player.yaw),headingZ=-Math.cos(player.yaw);
      const advance=(leftFoot.x-rightFoot.x)*headingX+(leftFoot.z-rightFoot.z)*headingZ;
      const stepTwist=clamp(advance/.44,-1,1)*gait;
      const settle=1-Math.exp(-dt*12);
      // The lifted boot is unloaded. Start a small transfer as its swing
      // begins, then let the measured lift carry the load through the step.
      // The swing side also covers short, slow lateral steps.
      const swingPhase=stepping?clamp(stepping.footprint.t/stepping.footprint.duration,0,1):0;
      // Begin the load transfer at toe-off, then ease it through the first part of the swing.
      const stepPreload=stepping?-stepping.side*.24*(1-smoothRamp(swingPhase/.28)):0;
      const load=clamp((leftFoot.lift-rightFoot.lift)/.10+stepPreload,-1,1);
      const supportRate=((Math.abs(load)>.001 && Math.abs(load)>Math.abs(supportShift))
        || load*supportShift<0) ? 12 : 7;
      supportShift+=(load-supportShift)*(1-Math.exp(-dt*supportRate));
      // Keep the arm drive tied to the measured foot separation. The swing-phase term
      // adds a small, smooth lead for the arm opposite the moving boot. Positive X
      // shoulder rotation carries the downward arm toward the astronaut's forward -Z.
      const armTarget=advance/Math.sqrt(.30+advance*advance);
      armSwing+=(armTarget-armSwing)*(1-Math.exp(-dt*28));
      const armPhase=stepping?-stepping.side*walkForward*Math.sin(Math.PI*swingPhase):0;
      // The foot that is about to land leads the opposing shoulder.
      // Use the swing arc for anticipation, without holding at a hard limit.
      const armGoal=(armSwing+.21*armPhase)*gait;
      freeArm+=(armGoal-freeArm)*(1-Math.exp(-dt*25));
      elbowFollow+=(freeArm-elbowFollow)*(1-Math.exp(-dt*14));
      wristFollow+=(elbowFollow-wristFollow)*(1-Math.exp(-dt*12));
      const armMotion=armSwing+.14*armPhase;
      stepRise+=((leftFoot.lift+rightFoot.lift)-stepRise)*settle;
      // Keep the breathing pose out of a turn, even during the brief
      // double support between steps. Ease it back as the boot settles.
      const stepActivity=smoothRamp(Math.max(stepRise/.033,Math.abs(turnLoad)/.9));
      const idleBlend=idleBase*(1-.85*stepActivity);
      // Carry the pack over the loaded boot. Share the vertical excursion
      // between the hip pivots and belt instead of moving the jacket alone.
      const travelLoad=phase==='surface'?gait*(1-Math.max(pose,drillDeployWeight)):0;
      const gaitSway=supportShift*(1+.39*travelLoad);
      // Allow the belt to settle on contact and the free hip to drop.
      // The foot targets stay fixed in world space.
      const unloadedWalk=travelLoad*(1-scanPoseWeight);
      const landing=stepping?smoothRamp((swingPhase-.67)/.33):0;
      settlingKnees+=(landing-settlingKnees)*(1-Math.exp(-dt*16));
      weightRoll+=(supportShift-weightRoll)*(1-Math.exp(-dt*15));
      const cushion=settlingKnees*unloadedWalk*.017;

      if (!poseYawReady) {
        poseYawSample = player.yaw;
        poseYawReady = true;
      }
      const yawDelta = wrapAngle(player.yaw - poseYawSample);
      poseYawSample = player.yaw;
      const turnRate = dt > 0.0001 ? clamp(yawDelta / dt, -1.8, 1.8) : 0;
      const drillFocus = Math.max(pose, drillDeployWeight);
      const scanPose = scanPoseWeight * (1 - smoothRamp(clamp(drillDeployWeight / .46, 0, 1)));
      const atHatch=rampWalk?smoothRamp((3.14-(player.x-shipAt.x))/.75):0;
      const braceLoad=Math.max(drillFocus,using ? .18 : 0);
      const supportEnvelope=(1-.65*atHatch)*(1-.88*braceLoad);
      const supportLift=.04*stepRise*(1-gait)*supportEnvelope;
      // Reuse the previous sole probes. The loaded boot contributes
      // most of the grade. Keep the head steadier than the shoulder line.
      const leftGrade=(legs[0].slopeX||0)*headingX+(legs[0].slopeZ||0)*headingZ;
      const rightGrade=(legs[1].slopeX||0)*headingX+(legs[1].slopeZ||0)*headingZ;
      const rightSupport=clamp(.5+.5*supportShift,0,1);
      const supportGrade=leftGrade*(1-rightSupport)+rightGrade*rightSupport;
      const groundPitch=clamp(-Math.atan(supportGrade)*.18,-.08,.08)*gait;
      const rampFlex=Math.abs(groundPitch);
      const flex=travelLoad*.064*smoothRamp((Math.abs(supportGrade)-.11)/.28);
      const levelRise=(.278*stepRise-.014)*travelLoad-flex-cushion;
      pelvisYaw+=(clamp(-stepTwist*.12+turnRate*.022,-.14,.14)-pelvisYaw)*(1-Math.exp(-dt*18));
      pelvisPitch+=(groundPitch*.72-pelvisPitch)*(1-Math.exp(-dt*8));
      waistSeal.position.x=(.022+.006*unloadedWalk)*gaitSway*supportEnvelope+.032*restLoad*idleBlend;
      const hipRoll=(.047*weightRoll*unloadedWalk-.009*supportShift*(1-unloadedWalk))*supportEnvelope;
      waistSeal.rotation.set(pelvisPitch,pelvisYaw,hipRoll-.025*restLoad*idleBlend);
      sampleBootContacts(using);
      const lowerBy=followSlope(dt,levelRise,pose,feed,transfer);
      const hipRise=levelRise-lowerBy;
      const targetYaw = drillFocus > 0.001 || scanPose > 0.001
        ? wrapAngle(Math.atan2(deposit.x - player.x, player.z - deposit.z) - player.yaw)
        : 0;
      const stepYaw = clamp(Math.atan2(walkRight, Math.max(.45, Math.abs(walkForward))), -.55, .55) * gait;
      const torsoYawTarget = clamp(-turnRate * .045 - stepYaw * .18 + .04 * armMotion * gait
        - targetYaw * (drillFocus * .19 + scanPose * .13), -.20, .20);
      const helmetYawLimit = .32 + .11 * scanPose;
      const helmetYawTarget = clamp(-turnRate * .055 - stepYaw * .34
        - targetYaw * (drillFocus * .49 + scanPose * .90)
        - stepTwist*.045 - .07 * armMotion * gait + idleGazeYaw*idleBlend,
        -helmetYawLimit, helmetYawLimit);
      torsoPoseYaw += (torsoYawTarget - torsoPoseYaw) * (1 - Math.exp(-dt * 7.5));
      helmetPoseYaw += (helmetYawTarget - helmetPoseYaw) * (1 - Math.exp(-dt * 12));
      // Keep the load over the planted boot. Lean less on the way back,
      // and release the extra pitch at the hatch and when using a tool.
      const packLean=(.047+.042*Math.max(0,walkForward)+.010*stepRise/.085)
        *travelLoad*(1-atHatch)*(1-scanPose);
      let helmetPitchTarget = -drillFocus * (.155 + .020 * feed) - gaitSway * gait * .012
        + walkForward * .040 * gait - groundPitch*.62 + idleGazePitch*idleBlend + .53*packLean;
      if (scanPose > 0) {
        // Aim at the middle of the exposed rock face, allowing for slope.
        const eyeHeight = waistHeight - lowerBy + trunkScale * (helmetBase + (1.09 - collarPivot) * helmet.scale.y);
        const drop = eyeHeight + avatar.position.y - depositRoot.position.y - .38;
        const pitch = -clamp(Math.atan2(drop, Math.max(1.2, target.distance)), -.16, .49);
        const bodyPitch = -walkForward * .055 * gait - packLean + groundPitch - .012 * breathing * idleBlend;
        helmetPitchTarget = lerp(helmetPitchTarget, pitch - bodyPitch, scanPose);
      }
      const tuningWeight=sunlineHardware?.blend||0;
      if(tuningWeight>0){
        helmetPitchTarget=lerp(helmetPitchTarget,-.345,tuningWeight);
        helmetPoseYaw=lerp(helmetPoseYaw,-.105,tuningWeight);
      }
      helmetPosePitch += (helmetPitchTarget - helmetPosePitch) * (1 - Math.exp(-dt * 10));

      // The head leads a turn. Transfer the load gradually between stances.
      turnLoad += (turnRate - turnLoad) * (1 - Math.exp(-dt * 10));
      const turnTransfer = turnLoad * .012;
      const toolTransfer = clamp(targetYaw * .045, -.014, .014) * drillFocus;
      // Narrow the arm swing as the pack passes between the hatch seals.
      const baseTorsoX = (.030+.008*unloadedWalk) * gaitSway * supportEnvelope + .014 * walkRight * gait
        + .016*restLoad*idleBlend + turnTransfer * (1 - .5 * pose);
      // Lower the pelvis at the lintel. The feet continue to solve
      // against the deck, so the knees take up the change in height.
      const duck=rampWalk?smoothRamp((2.73-(player.x-shipAt.x))/.57):0;
      waistSeal.position.y=waistHeight-.015-.052*duck+supportLift+hipRise;
      const baseTorsoY = waistHeight + (.25 * stepRise - .015) * gait - cushion - .06*duck + .006*breathing*idleBlend + supportLift-flex;
      const baseTorsoZ = -.006 * walkForward * gait - .004*breathing*idleBlend;
      const baseRotX = -.074*tuningWeight-walkForward * 0.055 * gait - packLean - .085*duck + groundPitch - .012*breathing*idleBlend;
      const baseRotZ = -walkRight * 0.06 * gait + (.010*gaitSway-.021*weightRoll*unloadedWalk) * supportEnvelope - .028*restLoad*idleBlend;
      // Shoulder swing is centred behind the wrist. On the forward
      // stroke the elbow folds while the forearm clears the thigh.
      const free=(1-.66*atHatch)*(1-.86*scanPose)*(1-tuningWeight)*(1-drillFocus);
      const shoulderDrive=freeArm*.392*(1-.5*atHatch);
      const centreSwing=.52*packLean-.118*unloadedWalk;
      const rightSwing=shoulderDrive+centreSwing;
      const leftSwing=-shoulderDrive+centreSwing;
      const shoulderRise=.0065*weightRoll*unloadedWalk;
      const rightFlex=Math.max(0,elbowFollow),leftFlex=Math.max(0,-elbowFollow);
      const deployLoad = smoothRamp(clamp(drillDeployWeight / .65, 0, 1));
      const braceDepth = .022 + .014 * feed + .006 * deployLoad;
      torso.position.set(
        lerp(baseTorsoX, .024 + .036 * transfer + toolTransfer + turnTransfer * .45, pose),
        lerp(baseTorsoY, waistHeight - braceDepth - .006 * stroke, pose)-lowerBy,
        lerp(baseTorsoZ, -.035 - .035 * feed - .02 * stroke - .010 * deployLoad, pose)
      );
      torso.rotation.x = lerp(baseRotX, -.205 - .07 * feed - .025 * stroke + (using ? Math.sin(drillTime * 90) * .003 : 0), pose)
        - .012 * deployLoad;
      const turnLean = -turnLoad * .025;
      const shoulderSettle = -.016 * drillFocus * (.45 + .55 * feed);
      torso.rotation.z = lerp(baseRotZ, -.065 * transfer + .012 * stroke, pose)
        + turnLean * (1 - .6 * pose) + shoulderSettle * pose;
      torso.rotation.y = torsoPoseYaw + (.11 * armMotion * gait - .28 * pelvisYaw)
        * (1-pose) * (1-.6*atHatch);
      helmet.rotation.set(helmetPosePitch, helmetPoseYaw,
        clamp(-torso.rotation.z * .36 - turnLoad * .008, -.04, .04));
      // The shell was modelled above the group's origin. Keep the neck
      // ring at the same point in the torso as the helmet looks around.
      helmet.position.set(0, collarPivot * helmet.scale.y, 0).applyQuaternion(helmet.quaternion).negate();
      helmet.position.y += helmetBase;

      // Let the shoulders open around the motor. The working pose sets
      // both endpoints of the grip before the right hand reaches back.
      // Start each solve at the neutral shoulder position. A cancelled
      // pickup must not carry any reach offset into the next step.
      rightArm.root.position.copy(shoulderRest);
      rightArm.root.position.y-=shoulderRise;
      leftArm.root.position.y=shoulderRest.y+shoulderRise;
      rightArm.root.rotation.x = lerp(rightSwing + (-.021 + .018*breathing + .025*restLoad)*idleBlend, .69 + .12 * feed + .025 * transfer, pose);
      const pivotCounter=gaitSway*supportEnvelope*(1-gait);
      rightArm.root.rotation.z = lerp(.177-.084*atHatch + .010*restLoad*idleBlend - .022*pivotCounter + free*(.051*freeArm*freeArm-.058*rightFlex), -0.07 - .012 * feed, pose);
      // Clear the previous IK yaw before the native hand is sampled.
      rightArm.root.rotation.y = 0;
      rightArm.joint.rotation.x = lerp(.272 + .065*gait + rampFlex + (.262*rightFlex-.087*leftFlex)*free + .025*restLoad*idleBlend,
        .28 + .12 * feed - .025 * transfer, pose);
      leftArm.root.rotation.y = 0;
      leftArm.root.rotation.x = lerp(leftSwing + (-.049 + .012*breathing - .018*restLoad)*idleBlend, .69 + .12 * feed - .025 * transfer, pose);
      leftArm.root.rotation.z = lerp(-.177+.084*atHatch - .008*restLoad*idleBlend - .022*pivotCounter - free*(.051*freeArm*freeArm-.058*leftFlex), 0.07 + .012 * feed, pose);
      leftArm.joint.rotation.x = lerp(.309 + .063*gait + rampFlex + (.262*leftFlex-.089*rightFlex)*free - .018*restLoad*idleBlend,
        .31 + .09 * feed + .025 * transfer, pose);
      if (scanPose > 0) {
        // Flare the elbow clear of the pack as the forearm rises.
        const shoulderX = .52 + .025 * breathing + .035 * walkForward * gait;
        leftArm.root.rotation.x = lerp(leftArm.root.rotation.x, shoulderX, scanPose);
        leftArm.root.rotation.z = lerp(leftArm.root.rotation.z, -.63 - .018 * gaitSway, scanPose);
        leftArm.joint.rotation.x = lerp(leftArm.joint.rotation.x, 1.48 + .035 * breathing, scanPose);
      }

      // The two hands arrive separately. Unclench in reverse order
      // so the carry hand stays on the tool all the way to the rack.
      const takeHandle=smoothRamp((drillDeployWeight-.085)/.15);
      const braceHandle=smoothRamp((drillDeployWeight-.62)/.23);
      const wristBias=free*(.19*wristFollow+.075*turnLoad);
      const wristLag=free*(elbowFollow-wristFollow);
      rightArm.glove.geometry.setGrip(Math.max(takeHandle,sunlineHardware ? sunlineHardware.blend : 0),rightArm.glove,
        wristBias,-.121*wristLag,.085*freeArm*free);
      leftArm.glove.geometry.setGrip(braceHandle,leftArm.glove,-wristBias,.121*wristLag,-.085*freeArm*free);
      const draw = smoothRamp(clamp((drillDeployWeight - handleReach) / (1 - handleReach), 0, 1));
      let len = .50;
      let toolLength = .50;
      let motorSeated = false;
      let tipSeated = false;
      if (!using && drillDeployWeight === 0) {
        // Idle path updates only the pack anchor's parent chain. It does not
        // traverse the full rig or evaluate a mining contact point.
        drillStowAnchor.getWorldPosition(drillStowWorldPosition);
        drillStowAnchor.getWorldQuaternion(drillStowWorldQuaternion);
        drillAssembly.position.copy(drillStowWorldPosition);
        drillAssembly.quaternion.copy(drillStowWorldQuaternion);
        drillStowAxisWorld.copy(drillUp).applyQuaternion(drillStowWorldQuaternion);
        drillTipWorld.copy(drillStowWorldPosition).addScaledVector(drillStowAxisWorld, .50);
        drillMotorInitialized = drillTipWorldInitialized = true;
        drillCrossGrip.position.set(.080, 0, 0);
        drillCrossGrip.quaternion.identity();
        drillCrossGrip.scale.set(.24 / .55, 1, 1);
        extendHandle(0,.24/.55,.080);
        drillAssembly.visible = true;
        drillTip.visible = true;
        drillLine.visible=false;
      } else {
        avatar.updateMatrixWorld(true);
        rightArm.hand.getWorldPosition(drillRightHandPoint);
        leftArm.hand.getWorldPosition(drillLeftHandPoint);
        drillHandAxis.copy(drillRightHandPoint).sub(drillLeftHandPoint).normalize();
        // Lift the outboard grip over the wrist as the barrel clears
        // the elbow. Return to the two-hand axis before contact.
        const carryTilt=smoothRamp((drillDeployWeight-.4)/.16)
          *(1-smoothRamp((drillDeployWeight-.73)/.14));
        drillHandAxis.y+=.36*carryTilt;
        drillHandAxis.normalize();
        drillGripCenter.copy(drillRightHandPoint).add(drillLeftHandPoint).multiplyScalar(0.5);
        drillStowAnchor.getWorldPosition(drillStowWorldPosition);
        drillStowAnchor.getWorldQuaternion(drillStowWorldQuaternion);
        drillStowAxisWorld.copy(drillUp).applyQuaternion(drillStowWorldQuaternion);
        drillTipTarget.copy(drillStowWorldPosition).addScaledVector(drillStowAxisWorld, .50);
        if (using) {
          targetContact(drillContactPoint);
          drillContactPoint.y = Math.max(drillContactPoint.y, heightAt(drillContactPoint.x, drillContactPoint.z) + .012);

        }
        if (!drillTipWorldInitialized) {
          drillTipWorld.copy(drillStowWorldPosition).addScaledVector(drillStowAxisWorld, .50);
          drillTipWorldInitialized = true;
        }


        // Ease the tool out around the astronaut's right side. This keeps the
        // barrel above the ground and clear of the torso during the draw.
        drillPathControlA.copy(drillPathControlALocal).applyMatrix4(avatar.matrixWorld);
        drillPathControlB.copy(drillPathControlBLocal).applyMatrix4(avatar.matrixWorld);
        // Guide the barrel outside the sleeve as it swings past the hip.
        const arc = Math.sin(Math.PI * draw);
        drillPathControlA.y += .065 * arc;
        drillPathControlB.y += .065 * arc;
        const oneMinusDraw = 1 - draw;
        const oneMinusDraw2 = oneMinusDraw * oneMinusDraw;
        const draw2 = draw * draw;
        const startWeight = oneMinusDraw2 * oneMinusDraw;
        const firstWeight = 3 * oneMinusDraw2 * draw;
        const secondWeight = 3 * oneMinusDraw * draw2;
        const endWeight = draw2 * draw;
        drillMotorTarget.set(
          startWeight * drillStowWorldPosition.x + firstWeight * drillPathControlA.x + secondWeight * drillPathControlB.x + endWeight * drillGripCenter.x,
          startWeight * drillStowWorldPosition.y + firstWeight * drillPathControlA.y + secondWeight * drillPathControlB.y + endWeight * drillGripCenter.y,
          startWeight * drillStowWorldPosition.z + firstWeight * drillPathControlA.z + secondWeight * drillPathControlB.z + endWeight * drillGripCenter.z
        );
        advanceDrillMotor(drillMotorTarget, dt);
        // Carry the retracted bit with the motor around the pack. Extend
        // towards the last contact only once the tool clears the shoulder.
        // Turn the retracted bit forward alongside the hip before extending
        // it across the front of the pressure suit.
        // Swing the retracted bit around the motor. A straight line
        // between the two tips cuts through the 380 mm drive housing.
        const turnBit=smoothRamp((drillDeployWeight-.42)/.25);
        const reach=smoothRamp((draw-.4)/.6);
        const forward=drillPathControlA.set(-.045+.15*draw,-.20,-.50)
          .normalize().applyQuaternion(avatar.quaternion);
        if(turnBit<=0)drillTipTarget.copy(drillStowAxisWorld);
        else if(turnBit>=1)drillTipTarget.copy(forward);
        else{
          const angle=drillStowAxisWorld.angleTo(forward);
          const weight=angle>1e-5?Math.sin(turnBit*angle)/Math.sin(angle):turnBit;
          drillTipTarget.copy(drillStowAxisWorld)
            .multiplyScalar(Math.cos(turnBit*angle)-weight*drillStowAxisWorld.dot(forward))
            .addScaledVector(forward,weight);
        }
        drillTipTarget.multiplyScalar(.50).add(drillMotorTarget);
        if (reach > 0) drillTipTarget.lerp(drillContactPoint, reach);
        advanceDrillTip(drillTipTarget, dt, true);
        motorSeated = drillAssembly.position.distanceTo(drillGripCenter) <= .001;
        drillDirection.copy(drillTipWorld).sub(drillAssembly.position);
        len = Math.max(.001, drillDirection.length());
        if (len > .001) {
          drillDirection.normalize();
          orientDrillAlong(drillDirection);
          drillAssembly.quaternion.copy(drillActiveQuaternion);
        } else drillAssembly.quaternion.copy(drillStowWorldQuaternion);
        drillInverseRotation.copy(drillAssembly.quaternion).invert();
        drillHandAxisLocal.copy(drillHandAxis).applyQuaternion(drillInverseRotation);
        drillCrossGrip.quaternion.setFromUnitVectors(drillRightAxis, drillHandAxisLocal);
        // Transfer the outboard carry axis to the two-hand grip.
        const openGrip = smoothRamp(clamp((draw - .32) / .68, 0, 1));
        const gripWidth = lerp(.24, drillRightHandPoint.distanceTo(drillLeftHandPoint), openGrip);
        // Only the telescopic length changes. Keep the rubber grip
        // diameter constant as it comes out of the clips.
        const offset=.080*(1-openGrip);
        drillCrossGrip.position.copy(drillHandAxisLocal).multiplyScalar(offset);
        extendHandle(drillDeployWeight,gripWidth/.55,offset);
        drillCrossGrip.scale.set(gripWidth / .55, 1, 1);

        drillAssembly.visible = true;
        drillTip.visible = true;
        tipSeated = using && drillTipWorld.distanceTo(drillContactPoint) <= .001;

        // Keep the motor connected until it is back in the pack.
        positionDrillLine();
        toolLength = len;
        const motorAtStow = drillAssembly.position.distanceTo(drillStowWorldPosition) <= .001;
        const tipAtStow = drillTipWorld.distanceTo(drillTipTarget) <= .001;
        if (!using && drillRetractPending && motorAtStow && tipAtStow) {
          drillAssembly.position.copy(drillStowWorldPosition);
          drillTipWorld.copy(drillTipTarget);
          drillAssembly.quaternion.copy(drillStowWorldQuaternion);
          drillDeployWeight = 0;
          closeGrip(0);
          drillLine.visible=false;
          drillRetractPending = false;
          toolLength = .50;
        }
      }

      drillBody.scale.y = Math.max(.001, toolLength - .36);
      drillBody.position.y = .36 + drillBody.scale.y * .5;
      const extension = clamp((toolLength - .36) / .54, .08, 1);
      drillFeedSleeve.scale.y = .21 * extension;
      drillFeedSleeve.position.y = toolLength - (.38 - stroke * .042) * extension;
      drillTip.scale.y = extension;
      drillTip.position.y = toolLength;
      if (pose > .01) drillTip.rotation.y += dt * 38 * pose;

      // Only full, exact two-hand contact advances the saved mining timer.
      if (using && drillDeployWeight === 1 && motorSeated && tipSeated) {
        drillInverseRotation.copy(drillAssembly.quaternion).invert();
        drillHandAxisLocal.copy(drillHandAxis).applyQuaternion(drillInverseRotation);
        drillCrossGrip.quaternion.setFromUnitVectors(drillRightAxis, drillHandAxisLocal);
        drillCrossGrip.scale.set(drillRightHandPoint.distanceTo(drillLeftHandPoint) / .55, 1, 1);
        dustTime += dt;
        if (dustTime > 0.12) { dustTime = 0; createSparks(); }
        // Only transmit motor vibration while both hands and the bit are seated.
        const right=camera.matrixWorld.elements;
        const pan=right[0]*(drillContactPoint.x-player.x)+right[2]*(drillContactPoint.z-player.z);
        suit?.drill(.6+.4*feed,clamp(pan,-.65,.65));
        drillTime += dt;
        if (drillTime >= contactSeconds) {
          const nextMined = Math.min(deposit.total, mined + 1);
          const nextClay = Math.min(3, clay + 1);
          const ok = commit(Object.assign({ clay: nextClay, mined: nextMined }, positionPatch()));
          if (ok) {
            mined = nextMined;
            clay = nextClay;
            localCargo = true;
            updateDepositVisual();
            updateCargoVisual();
            drillTime = 0;
            if (clay >= 3 || mined >= deposit.total) {
              stopDrill();
            }
            const result = mined >= deposit.total ? ' · Seam empty' : clay >= 3 ? ' · Cargo full' : '';
            showMessage(`+1 ${resource}` + result);
          } else {
            stopDrill(false);
            showMessage(cutFailed);
          }
        }
      } else if (using) {
        suit?.drill(0,0);
        drillTime = 0;
      }
      if (!remote && drillTime > 0) {
        coreStrike.set(drillContactPoint.x - scanOrigin.x, drillContactPoint.y,
          drillContactPoint.z - scanOrigin.y, Math.min(1, drillTime / contactSeconds));
      } else coreStrike.w = 0;
      // Solve the shoulder before aligning the palm with the handle.
      if (drillDeployWeight > 0) {
        if(drillDeployWeight<1){
          reachGrip(rightArm,drillDeployWeight);
          rightArm.joint.updateWorldMatrix(true,false);
          if(drillDeployWeight>.71){
            reachGrip(leftArm,drillDeployWeight);
            leftArm.joint.updateWorldMatrix(true,false);
          }
        }
        closeGrip(braceHandle);
      }
      updateSunlineArm(dt);
      updateBootContact(dt,using,pose,feed,transfer,duck,hipRise);
      const carrying=1-smoothRamp((drillDeployWeight-.001)/.062);
      clearPocket(leftArm,legs[0],carrying*(1-scanPose)*(1-atHatch));
      clearPocket(rightArm,legs[1],carrying*(1-tuningWeight)*(1-atHatch));
      updateLimbClothFlex();
    }

    let focus = 0;
    let boomAngle = NaN;
    let boomSpeed = 0;
    let recoveryTime = 0;
    const seamCentre=new T.Vector3(), heldOffset=new T.Vector3();
    const egressEyeOffset=new T.Vector3(1,2.1,-2.9);
    const aim = new T.Vector3(), right = new T.Vector3(), focusPoint = new T.Vector3();
    // Fit after the hull can shorten the boom. Frame the whole seam
    // through each cut. In portrait also keep both ends of the tool
    // in view as it retracts and the fragments fall.
    function fitDrillView(blend,compact=0) {
      if(blend<=0){
        if(camera.view && camera.view.enabled){
          camera.zoom=1;
          camera.clearViewOffset();
        }
        return;
      }
      camera.updateMatrixWorld();
      const m=camera.matrixWorldInverse.elements;
      const fy=1/Math.tan(camera.fov*Math.PI/360),fx=fy/camera.aspect;
      let l=Infinity,r=-Infinity,b=Infinity,t=-Infinity;
      const close=camera.aspect<.92;
      for(let k=-2;k<clastLayout.length+(close?2:0);k++){
        const part=k<0?avatar.position:k<clastLayout.length?null:
          k===clastLayout.length?drillTipWorld:drillAssembly.position;
        const rock=part?null:clastLayout[k];
        const x=part?part.x:deposit.x+rock[0];
        const y=part?part.y+(k===-2?1.72:k===-1?.23:0):depositRoot.position.y+.28;
        const z=part?part.z:deposit.z+rock[1];
        const w=rock?Math.max(rock[2],rock[4])+.07:k<0?.46:k===clastLayout.length?.42:.34;
        const h=rock?.55:k<0?.38:.31;
        const dx=m[0]*x+m[4]*y+m[8]*z+m[12];
        const dy=m[1]*x+m[5]*y+m[9]*z+m[13];
        const d=Math.max(1,-(m[2]*x+m[6]*y+m[10]*z+m[14]));
        const u=fx*dx/d,v=fy*dy/d;
        const ex=fx*w*Math.sqrt(1+(dx/d)**2)/(d-.12);
        const ey=fy*h*Math.sqrt(1+(dy/d)**2)/(d-.12);
        l=Math.min(l,u-ex);r=Math.max(r,u+ex);
        b=Math.min(b,v-ey);t=Math.max(t,v+ey);
      }
      // Reserve the status strip above and the readout below the boots.
      const halfHeight=close?.48-.14*compact:.87;
      const strength=smoothRamp(blend/.46);
      // The mission card sits in the upper left. On a wide screen a
      // long reach can place the helmet behind it, especially at an
      // oblique angle. Reserve that edge only as the suit rises into it.
      const leftLimit=.87-.46*smoothRamp((camera.aspect-1.38)/.38)*smoothRamp((t-.32)/.28);
      const zoom=Math.min(close?1.10:1,(leftLimit+.87)/(r-l),2*halfHeight/(t-b));
      const sx=clamp(0,r*zoom-.87,l*zoom+leftLimit);
      const sy=clamp(0,t*zoom-halfHeight,b*zoom+halfHeight);
      camera.zoom=lerp(1,zoom,strength);
      camera.setViewOffset(camera.aspect,1,sx*strength*camera.aspect*.5,-sy*strength*.5,camera.aspect,1);
    }
    // Near the ramp the boom swings clear of the lander. Fit the target
    // and the pilot from that safe eye point, without moving through a rail.
    const surveyLook = new T.Vector3(), surveyPilot = new T.Vector3();
    const surveyRotation = new T.Quaternion();
    let framingSurvey = 0;
    function frameSurvey(dt, distanceToLander, orbit) {
      const target = facingDeposit();
      const ready = !shipWalk && oxygen > 10 && !clay && !mined && phase === 'surface';
      const desired = ready ? smoothRamp((6.3-distanceToLander)/1.65)
        * smoothRamp((.89-target.angle)/.40) * smoothRamp((16-target.distance)/1.5) : 0;
      if (!desired && !framingSurvey) return;
      const step = dt * 3.2;
      framingSurvey += clamp(desired-framingSurvey, -step, step);
      const weight = smoothRamp(framingSurvey) * (1 - smoothRamp(orbit/.45));
      if (!weight) return;

      const point = surveyLook.set(deposit.x,depositRoot.position.y+.45,deposit.z);
      camera.updateMatrixWorld();
      point.project(camera);
      const amount = weight * smoothRamp(Math.max((Math.abs(point.x)-.48)/.37, (Math.abs(point.y)-.28)/.36));
      if (!amount) return;
      surveyRotation.copy(camera.quaternion);
      const eye = camera.position;
      surveyPilot.copy(avatar.position);
      surveyPilot.y += .94;
      surveyPilot.sub(eye).normalize();
      point.set(deposit.x,depositRoot.position.y+.45,deposit.z).sub(eye).normalize();
      point.add(surveyPilot).add(eye);
      camera.lookAt(point);
      camera.quaternion.slerp(surveyRotation,1-amount);
      camera.updateMatrixWorld();
      point.set(deposit.x,depositRoot.position.y+.48,deposit.z).project(camera);
      surveyPilot.copy(avatar.position).project(camera);
      const edge = Math.max(Math.abs(point.x),Math.abs(surveyPilot.x));
      const zoom = Math.min(1, .64/Math.max(.01,edge), .51/Math.max(.01,Math.abs(point.y),Math.abs(surveyPilot.y)));
      camera.zoom = lerp(1,zoom,amount);
      camera.setViewOffset(camera.aspect,1,0,0,camera.aspect,1);
    }

    function updateCamera(dt) {
      const w = Math.max(1, host.clientWidth || window.innerWidth || 1);
      const h = Math.max(1, host.clientHeight || window.innerHeight || 1);
      if (Math.abs(camera.aspect - w / h) > 0.0001) {
        camera.aspect = w / h;
        camera.updateProjectionMatrix();
      }
      if (phase !== 'surface') {
        fitDrillView(0);
        const t = smoothRamp((clock-approachEnd)/(touchdown-approachEnd));
        marker.visible=scanRing.visible=false;
        // The orbital handoff stays fixed. Widen the final approach on
        // narrow displays and share the endpoint with the boarding camera.
        const back=remote?1:Math.max(1.10,.77/camera.aspect);
        const centre=remote?1.95:.35+.60*smoothRamp((camera.aspect-.60)/.60);
        const eyeY=remote?4.2:4.95;
        const aimY=remote?2:2.78;
        camera.position.set(shipAt.x+lerp(13,6.4*back,t),ship.position.y+lerp(15,eyeY,t),shipAt.z+lerp(20,8.8*back,t));
        if(phase!=='egress')camera.lookAt(shipAt.x+centre*t,ship.position.y+lerp(1.7,aimY,t),shipAt.z);
        if(clock<approachEnd){
          // Keep the ship at a fixed distance. A shallow arc shows the
          // landing site without pitching into an overhead view. The
          // angular velocity is zero at both joins, including on abort.
          const q=clamp((clock-entry)/(approachEnd-entry),0,1);
          const tilt=bennu?bennuPitch():.24*Math.sin(q*Math.PI)**2;
          const radius=Math.hypot(13,20), angle=Math.atan2(13.3,radius)+tilt;
          const range=Math.hypot(13.3,radius);
          camera.position.set(shipAt.x+13*range*Math.cos(angle)/radius,
            ship.position.y+1.7+range*Math.sin(angle),shipAt.z+20*range*Math.cos(angle)/radius);
          camera.lookAt(shipAt.x,ship.position.y+1.7,shipAt.z);
        }
        if(phase==='ascent' && phaseTime<rampWalk.duration){
          // Orbit around the walking suit. A straight line between the two
          // camera positions can cross the player after a turn near the hull.
          const u=smoothRamp(phaseTime/rampWalk.sweep);
          const dock=smoothRamp((phaseTime-rampWalk.end)/.82);
          const azimuth=lerp(rampWalk.angle,Math.atan2(8.8,6.4),u);
          const radius=lerp(rampWalk.radius,8.6,u);
          camera.position.set(player.x+Math.cos(azimuth)*radius,
            lerp(boardEye.y,4.2,u),player.z+Math.sin(azimuth)*radius);
          camera.position.lerp(focusPoint.set(shipAt.x+6.4*back,eyeY,shipAt.z+8.8*back),dock);
          aim.set(player.x,avatar.position.y+1.14,player.z);
          aim.addScaledVector(boardOffset,1-u);
          aim.lerp(focusPoint.set(shipAt.x+centre,aimY,shipAt.z),dock);
          camera.lookAt(aim);
        }
        if(phase!=='egress')return;
        groundEye.copy(camera.position);
      }
      // Aim ahead along the survey route as the suit turns off the ramp.
      const bearing=phase==='egress'?Math.atan2(deposit.x,-deposit.z):player.yaw;
      playerForward.set(Math.sin(bearing), 0, -Math.cos(bearing));
      right.set(Math.cos(bearing),0,Math.sin(bearing));
      const py=floorAt(player.x,player.z);
      const portrait=camera.aspect<.8;
      const portraitDrill=camera.aspect<.92;
      const desired = drillActive ? 1 : 0;
      // Accelerate and brake over the outer fifths of the orbit. The
      // middle travels at constant speed. The slope reaches zero before
      // normal steering takes over, without a delayed high-speed catch-up.
      focus += clamp(desired-focus,-dt*.74,dt*.86);
      const ramp=Math.min(focus,1-focus);
      const progress=(ramp<.2?2.5*ramp*ramp:ramp-.1)/.8;
      const blend=focus<.5?progress:1-progress;
      // Keep the portrait work view through contact. The original blend still
      // drives the HUD and the landscape camera.
      const orbitBlend=portraitDrill?smoothRamp(focus):blend;
      const tight=blend>.1;
      const returning = oxygen <= 10 || !!shipWalk ||
        (Math.hypot(player.x-shipAt.x, player.z-shipAt.z) <= 2.9 &&
          (pendingFlight || isCinder || clay > 0 || mined >= deposit.total));
      marker.visible=scanRing.visible=scanned&&clay<3&&mined<deposit.total&&phase==='surface'&&!returning&&!tight&&(!freeWalkActive()||locating);
      ui.reticle.style.visibility=tight?'hidden':'';
      // On a wide display the HUD leaves less room above the boots.
      // Move the follow camera forward and down together. Return to the
      // longer boom beside the ramp to retain the existing rail clearance.
      const wide=smoothRamp((camera.aspect-1.12)/.48)*smoothRamp((w-570)/240);
      const follow=wide*smoothRamp((Math.hypot(player.x-shipAt.x,player.z-shipAt.z)-4.6)/1.6);
      const back=portrait?5.95:5.85-1.22*follow;
      const shoulder=portrait?1.45:2.35-.12*follow;
      camera.position.set(player.x,py+3.07-.52*follow+viewPitch*1.25,player.z)
        .addScaledVector(playerForward,-back).addScaledVector(right,shoulder);
      // Raise the projected boots above the compact portrait readout.
      const compact=portrait?smoothRamp((720-h)/150):0;
      aim.set(player.x,py+1.23-viewPitch*.35-.39*compact,player.z)
        .addScaledVector(playerForward,portrait?1.95:2.5-.60*follow)
        .addScaledVector(right,portrait?-.42+.76*compact:0);
      const baseX=camera.position.x,baseY=camera.position.y,baseZ=camera.position.z;
      if(orbitBlend>0){
        // Orbit a stable centre while the bit advances.
        // After release, carry this offset with the suit through the turn.
        if(drillActive){
          heldOffset.set(deposit.x+.12-player.x,0,deposit.z+.07-player.z);
        }
        const point=seamCentre.copy(avatar.position).add(heldOffset);
        focusPoint.set((player.x+point.x)*.5,py+.79,(player.z+point.z)*.5);
        const reach=heldOffset.length();
        const distance=portraitDrill
          ? clamp(4.15+reach*.18,4.25,5.15)
          : Math.max(4.28-.63*wide,(reach+1.32)/camera.aspect);
        aim.lerp(focusPoint,orbitBlend);
        // Stay just outside the working shoulder so the hands and bit separate.
        if(portraitDrill){
          // At close range the near glove can hide the tip. Swing
          // towards the side of the shaft as its exposed length falls.
          const side=smoothRamp((3.28-reach)/.83);
          const angle=.692*(1-side);
          focusPoint.addScaledVector(right,distance*Math.cos(angle))
            .addScaledVector(playerForward,-distance*Math.sin(angle));
        }else{
          focusPoint.addScaledVector(right,distance*.994).addScaledVector(playerForward,distance*.11);
        }
        focusPoint.y+=.99;
        // Keep the camera on an orbit around the suit during the return sweep.
        // A straight line between the drill and follow views can cross the body.
        const baseDx=baseX-player.x,baseDz=baseZ-player.z;
        const drillDx=focusPoint.x-player.x,drillDz=focusPoint.z-player.z;
        const baseRadius=Math.hypot(baseDx,baseDz),drillRadius=Math.hypot(drillDx,drillDz);
        const baseAngle=Math.atan2(baseDz,baseDx),drillAngle=Math.atan2(drillDz,drillDx);
        const angleDelta=Math.atan2(Math.sin(drillAngle-baseAngle),Math.cos(drillAngle-baseAngle));
        const orbitAngle=baseAngle+angleDelta*orbitBlend;
        const orbitRadius=baseRadius+(drillRadius-baseRadius)*orbitBlend;
        const arc=4*orbitBlend*(1-orbitBlend);
        camera.position.set(player.x+Math.cos(orbitAngle)*orbitRadius,
          baseY+(focusPoint.y-baseY)*orbitBlend,player.z+Math.sin(orbitAngle)*orbitRadius)
          .addScaledVector(right,arc*.38);
        camera.position.y+=arc*.58;
      }
      // Measure the safe arc from the direction away from the ship.
      // Lock the previous tangent while the requested boom crosses the
      // hull. A nearest-side choice alone flips the camera on a pivot.
      const dx=camera.position.x-player.x,dz=camera.position.z-player.z;
      const ox=player.x-shipAt.x,oz=player.z-shipAt.z;
      const radius=Math.max(.001,Math.hypot(dx,dz)),d=Math.hypot(ox,oz);
      const away=Math.atan2(oz,ox),requested=Math.atan2(dz,dx);
      // The pressure door and rails extend beyond the circular hull.
      const door=2.35+.55*smoothRamp((ox-1.1)/1.25);
      const room=Math.min(door,Math.max(0,d-.06));
      // Far enough from the lander, slide the camera in front of it.
      // Keep the full arm elsewhere. This avoids sending the camera the
      // long way around the suit when only its tip would touch the hull.
      const gap=d-room;
      const tuck=Math.max(0,radius-gap+.12)*smoothRamp((gap-4.35)/.75);
      const clearRadius=radius-tuck;
      const blocked=room>0 && gap<clearRadius;
      const prev=Number.isFinite(boomAngle)?boomAngle:requested;
      // Keep the outer end of a long boom from racing around the
      // lander as it clears the hull. Shorter views can turn faster.
      const rampX0=shipAt.x+2.07,rampX1=rampX0+2.08;
      const nearestX=clamp(player.x,rampX0,rampX1);
      const railGap=Math.abs(oz)-railX;
      const rampDistance=Math.hypot(player.x-nearestX,Math.max(0,railGap));
      const nearRail=smoothRamp((2.7-rampDistance)/1.65)*smoothRamp((railGap+.4)/1.16)*(1-blend);
      // Reserve some of the speed budget for turning near the rails.
      // Allow for the camera moving radially as the framing changes and
      // for the astronaut stepping backwards during the return arc.
      // The actual boom can still be behind its target when focus reaches
      // zero. Ease back to the normal turn speed as that last arc settles.
      recoveryTime=blend>0?.85:Math.max(0,recoveryTime-dt);
      const orbitSpeed=drillActive?8.5:lerp(16.5,8.4,smoothRamp(recoveryTime/.60));
      const rate=dt*Math.min(3.2,(orbitSpeed-2.5*nearRail)/(radius+1.9*nearRail));
      if(blocked){
        const tangent=Math.sqrt(d*d-room*room);
        const hullLimit=Math.PI-(clearRadius>=tangent?Math.asin(room/d):
          Math.acos(clamp((d*d+clearRadius*clearRadius-room*room)/(2*d*clearRadius),-1,1)));
        // The two rear struts extend past the hull. Close to them,
        // keep the lens on the outward side of the landing pads.
        // Ease back to the hull tangent as the player walks away.
        const rear=smoothRamp((-ox-.25)/1.8)*smoothRamp((4.95-d)/1.85);
        const limit=lerp(hullLimit,Math.min(hullLimit,1.14),rear);
        // The hull tangent can put a handrail in front of the boots.
        // Trim only the end facing the ramp. Fade the margin with the
        // same distance and drill weight used by the camera lift.
        const edge=.34*nearRail;
        const lo=oz>0?-limit+edge:-limit,hi=oz<0?limit-edge:limit;
        const from=clamp(wrapAngle(prev-away),lo,hi);
        const wanted=wrapAngle(requested-away);
        // Stay on this side until the boom can clear the ship. Then
        // follow the desired angle via the free arc, not through the hull.
        const side=Number.isFinite(boomAngle)?(from||wanted):wanted;
        const to=Math.abs(wanted)>limit?(side<0?lo:hi):clamp(wanted,lo,hi);
        let step=clamp(to-from,-rate,rate);
        if(dt>0 && nearRail>0 && !recoveryTime && phase==='surface'){
          // Follow the free arc without an abrupt change of direction as
          // the requested view clears the hull. Begin braking in time to
          // stop at the target, including a stop at the end of the arc.
          const acceleration=10,change=acceleration*dt;
          const travel=to-from;
          const speed=rate/dt*(1-.1*nearRail);
          const stoppingSpeed=Math.sqrt(2*acceleration*Math.abs(travel)+change*change*.25)-.5*change;
          const target=Math.sign(travel)*Math.min(speed,stoppingSpeed,Math.abs(travel)/dt);
          const next=boomSpeed+clamp(target-boomSpeed,-change,change);
          step=clamp(lerp(step,next*dt,smoothRamp(nearRail/.45)),lo-from,hi-from);
        }
        boomAngle=away+from+step;
        boomSpeed=dt>0?step/dt:0;
      }else{
        const step=clamp(wrapAngle(requested-prev),-rate,rate);
        boomAngle=prev+step;
        boomSpeed=dt>0?step/dt:0;
      }
      const reachXZ=tuck>0?radius-tuck*smoothRamp((-Math.cos(boomAngle-away)-.18)/.60):radius;
      camera.position.x=player.x+Math.cos(boomAngle)*reachXZ;
      camera.position.z=player.z+Math.sin(boomAngle)*reachXZ;
      // Reduce shoulder lead when the boom swings away from the aim line.
      const angleError=Math.abs(wrapAngle(boomAngle-requested));
      const centreWeight=lerp(.93*smoothRamp(angleError/.75),
        .46+.47*smoothRamp(angleError/.94),nearRail);
      aim.lerp(focusPoint.set(player.x,py+1.07,player.z),centreWeight);
      // Keep the player's heading. Lift the boom along an arc when a rail
      // lies between the suit and the camera. Ease back to shoulder height
      // with distance from the ramp, or as the player turns away from it.
      if(nearRail>0){
        const toward=-Math.sign(oz)*Math.sin(boomAngle);
        const rise=nearRail*smoothRamp((toward+1)/1.6);
        const dy=camera.position.y-py,reach=Math.hypot(radius,dy)-rise*.43;
        // Lift without extending the boom. A shorter sight line clears
        // the outside heel without looking steeply down on the suit.
        const pitch=lerp(Math.atan2(dy,radius),.889,rise);
        camera.position.x=player.x+Math.cos(boomAngle)*Math.cos(pitch)*reach;
        camera.position.z=player.z+Math.sin(boomAngle)*Math.cos(pitch)*reach;
        camera.position.y=py+Math.sin(pitch)*reach;
        // Keep the outcrop below the arrival message while the boom is raised.
        aim.addScaledVector(right,rise*(portrait?.72:.35))
          .addScaledVector(playerForward,rise*(portrait?1.06:.4))
          .lerp(focusPoint.set(player.x,py+1.07,player.z),rise*.29);
      }
      // Check the slopes along the sight line, including the near clip plane.
      for(let i=1;i<=6;i++){
        const t=i/6,x=player.x+(camera.position.x-player.x)*t,z=player.z+(camera.position.z-player.z)*t;
        const minimum=floorAt(x,z)+.47;
        camera.position.y=Math.max(camera.position.y,py+1.35+(minimum-py-1.35)/t);
      }
      for(const rock of rockRecords){
        const r=Math.max(rock.scaleX,rock.scaleZ)+.24;
        if(Math.abs(rock.x-camera.position.x)<r && Math.abs(rock.z-camera.position.z)<r)
          camera.position.y=Math.max(camera.position.y,heightAt(rock.x,rock.z)+rock.top+.2);
      }
      if(phase==='egress'){
        // Rise as the hatch opens. Follow the suit over the rail, then
        // turn towards the outcrop as the player leaves the ramp.
        // Blend the aim in world space so the suit stays in frame.
        const blend=smoothRamp((phaseTime-2.7)/(rampWalk.duration-2.7));
        const arc=smoothRamp((phaseTime-.08)/1.22);
        camera.position.lerp(groundEye,1-blend).addScaledVector(egressEyeOffset,arc*(1-blend));
        egressAim.set(shipAt.x+(remote?1.95:.35+.60*smoothRamp((camera.aspect-.60)/.60)),ship.position.y+(remote?2:2.78),shipAt.z)
          .lerp(focusPoint.set(player.x,py+1,player.z),arc).lerp(aim,blend);
        camera.lookAt(egressAim);
      }else {
        camera.lookAt(aim);
        fitDrillView(orbitBlend,compact);
        frameSurvey(dt, d, orbitBlend);
      }
    }

    // Project a single aiming mark onto the outcrop. The camera follows
    // over one shoulder, so screen centre rarely points at the deposit.
    const sight = new T.Vector3();
    let sightX = -1, sightY = -1;
    function updateSurveySight(enabled, aligned) {
      if (!enabled && sightX === -1 && !scanActive && !scanPlane.w) return;
      scanPlane.w = 0;
      if (scanActive) {
        const t = Math.min(1, scanTime / scanSeconds);
        scanPlane.z = quietScan?.matches ? 2.1 : (t * 2 - 1) * 1.47;
        scanPlane.w = smoothRamp(t * 9) * smoothRamp((1 - t) * 8);
      }
      if (enabled) {
        camera.updateMatrixWorld();
        sight.set(deposit.x, depositRoot.position.y + .86, deposit.z).project(camera);
        enabled = Math.abs(sight.x) < .87 && Math.abs(sight.y) < .75 && Math.abs(sight.z) < 1;
      }
      if (enabled) {
        const x = Math.round((1 + sight.x) * 5000), y = Math.round((1 - sight.y) * 5000);
        if (sightX !== x) ui.reticle.style.left = x / 100 + '%';
        if (sightY !== y) ui.reticle.style.top = y / 100 + '%';
        sightX = x;
        sightY = y;
      } else if (sightX !== -1) {
        ui.reticle.style.left = ui.reticle.style.top = '';
        sightX = sightY = -1;
      }
      ui.reticle.classList.toggle('survey-lock', enabled);
      ui.reticle.classList.toggle('survey-aimed', enabled && aligned);
    }

    function freeExploreEnabled() {
      try { return !!createMars.freeExploration?.(); }
      catch (error) { return false; }
    }
    function freeWalkActive() {
      return freeExploreEnabled() && phase === 'surface' && oxygen > 25 &&
        !shipWalk && !pendingFlight && !scanActive && !drillActive &&
        descentRetry <= 0 && !orbitRetry && !leaving;
    }

    function setHudText(node, value) {
      if (node.textContent !== value) node.textContent = value;
    }
    function updateQuest(target, inRange, inAim, available, shipD, freeWalk) {
      let code = 0, icon = '', title = '', detail = '';
      if (phase === 'descent') code = 1;
      else if (phase === 'abort') code = 2;
      else if (phase === 'egress') code = 3;
      else if (phase === 'ascent' && phaseTime < rampWalk.duration) code = 4;
      else if (phase === 'ascent') code = 5;
      else if (shipWalk) code = shipWalk.pin ? 36 : 33;
      else if (oxygen <= 10) code = shipD <= 2.9 ? 32 : 35;
      else if (pendingFlight && shipD <= 2.9) code = 32;
      else if (scanActive) code = 22;
      else if (shipD <= 2.9 && !clay && mined >= deposit.total) code = 34;
      else if (isCinder && shipD <= 2.9 && !clay) code = 32;
      else if (drillActive) code = 23;
      // Cargo from the other site must not hide the scan on a fresh seam.
      else if (clay > 0 && ((localCargo && mined) || !available || shipD <= 2.9)) code = shipD <= 2.9 ? 32 : clay >= 3 || mined >= deposit.total ? 31 : 30;
      else if (!scanned) code = target.distance > 15 ? 10 : target.angle > scanLimit ? 11 : 12;
      else if (!available) code = 31;
      else if (!inRange) code = 20;
      else if (!inAim) code = 21;
      else code = 24;

      ui.board.classList.toggle('is-next', !freeWalk &&
        (code === 30 || code === 31 || code === 32 || code === 34 || code === 35));
      if (code === questCode && clay === questClay && mined === questMined && questFlight === pendingFlight) return;
      questFlight = pendingFlight;
      questCode = code;
      questClay = clay;
      questMined = mined;
      if (code === 1) { icon = '↘'; title = 'LANDING IN PROGRESS'; detail = 'Touchdown at ' + siteName + ' is underway.'; }
      else if (code === 2) { icon = '↗'; title = 'RETURNING TO ORBIT'; detail = 'The landing abort is in progress.'; }
      else if (code === 3) { icon = '⌖'; title = 'DISEMBARK'; detail = 'Follow the ramp onto the surface.'; }
      else if (code === 4) { icon = '⇧'; title = 'BOARDING THE SHIP'; detail = 'Lift-off starts when the ramp closes.'; }
      else if (code === 5) { icon = '⇧'; title = 'LIFTING OFF'; detail = 'Cargo is secured for the return.'; }
      else if (code === 10) { icon = '⌖'; title = 'MOVE TO THE ' + targetShortName; detail = 'Get within 15 m to scan.'; }
      else if (code === 11) { icon = '⌖'; title = 'AIM AT THE ' + targetShortName; detail = 'Turn towards the target.'; }
      else if (code === 12) { icon = '◎'; title = 'SCAN THE ' + targetShortName; detail = options.steadyScan ? 'Wide aim · 1.10 s' : 'Select Scan.'; }
      else if (code === 20) { icon = '⌖'; title = `MOVE TO THE ${cargoLabel} SEAM`; detail = 'Move within 4.35 m to drill.'; }
      else if (code === 21) { icon = '⌖'; title = `AIM AT THE ${cargoLabel} SEAM`; detail = 'Center the marker before drilling.'; }
      else if (code === 22) { icon = '◎'; title = 'SCANNING'; detail = 'Keep the target in view.'; }
      else if (code === 23) { icon = '⛏'; title = 'KEEP HOLDING'; detail = 'Maintain drill contact with the seam.'; }
      else if (code === 24) { icon = '⛏'; title = 'HOLD TO DRILL'; detail = 'Keep the marker in sight.'; }
      else if (code === 35) { icon = '↗'; title = 'RETURN TO THE SHIP'; detail = 'Oxygen reserve. Select Walk to ship.'; }
      else if (code === 34) { icon = '⇧'; title = 'BOARD AND LIFT OFF'; detail = `This ${resource} seam is empty.`; }
      else if (code === 36) { icon = '⌖'; title = 'WALKING TO PIN'; detail = 'Move or look to stop.'; }
      else if (code === 33) { icon = '↗'; title = 'WALKING TO SHIP'; detail = 'You will stop before boarding.'; }
      else if (code === 32) { icon = '⇧'; title = 'BOARD AND LIFT OFF'; detail = pendingFlight ? 'Course set for ' + pendingFlight.name + '.' : clay ? `Take the ${resource} to your cabin.` : 'Return to orbit when ready.'; }
      else {
        icon = '↗';
        title = 'SELECT WALK TO SHIP';
        detail = clay >= 3 ? 'Cargo full. Follow the guided route.'
          : mined >= deposit.total ? (isCinder ? 'The ' + depositNoun + ' is empty. Follow the guided route.' : 'Seam empty. Follow the guided route.')
          : `1 ${resource} is enough. Extra ${resource} is optional.`;
      }
      // Keep the optional Mission panel current without moving focus.
      setHudText(ui.questIcon, icon);
      setHudText(ui.questTitle, title);
      setHudText(ui.questNote, detail);
    }

    function updateHud(dt) {
      updateOxygenDisplay();
      ui.reportButton.disabled = phase !== 'surface';
      ui.relayButton.hidden = phase !== 'surface' || typeof createMars.relay !== 'function';
      ui.relayButton.disabled = phase !== 'surface' || typeof createMars.relay !== 'function';
      const freeWalk = freeWalkActive();
      root.classList.toggle('freeWalk', freeWalk);
      const target = facingDeposit();
      const shipD = distanceToShip();
      const inAim = target.angle <= 0.3;
      const inRange = target.distance <= 4.35;
      setHudText(ui.clay, String(clay));
      if (messageTime > 0) {
        messageTime = Math.max(0, messageTime - dt);
        if (!messageTime) ui.message.classList.remove('is-visible');
      }
      // A cancelled guided walk must not send the player back to the
      // deposit when the suit is already using its protected reserve.
      const manualReturn = oxygen <= 10 && !shipWalk && shipD > 2.9;
      const returning = phase === 'surface' && (oxygen <= 10 || !!shipWalk || (shipD <= 2.9 && (pendingFlight || isCinder || clay > 0 || mined >= deposit.total)));
      const pin = shipWalk?.pin;
      if (pin) setHudText(ui.range, Math.hypot(pin.x - player.x, pin.z - player.z).toFixed(1) + ' m');
      else if (phase === 'surface') setHudText(ui.range, returning ? 'SHIP ' + shipD.toFixed(1) + ' m' : 'RANGE ' + target.distance.toFixed(1) + ' m');
      const inReach = scanned ? inRange : target.distance <= 15;
      const aligned = scanned ? inAim : target.angle <= scanLimit;
      const available = mined < deposit.total && clay < 3;
      // A full pack prevents extraction, but a survey needs no cargo slot.
      const hasTarget = !scanned || available;
      const ready = hasTarget && aligned && inReach;
      const canLocate = freeWalk && !returning && hasTarget && (scanned || !aligned || !inReach);
      if (!freeWalk || returning || !hasTarget) locating = false;
      root.classList.toggle('locating', locating);
      setHudText(scanLabel, canLocate ? locating ? 'HIDE' : 'LOCATE' : 'SCAN');
      setHudText(drillLabel, scanned && mined >= deposit.total ? 'SEAM EMPTY' : clay >= 3 ? 'CARGO FULL' : 'HOLD TO DRILL');
      updateQuest(target, inRange, inAim, available, shipD, freeWalk);
      ui.aim.classList.toggle('is-good', phase === 'surface' && !returning && ready);
      ui.reticle.classList.toggle('is-good', ready && scanned);
      // The inbound scene is built over several frames. Its materials
      // and outcrop are only available after touchdown.
      if (phase === 'surface') updateSurveySight((!freeWalk || locating) && !returning && !scanned && oxygen > 10, aligned && inReach);
      const shipAngle = Math.atan2(shipAt.x - player.x, -(shipAt.z - player.z));
      ui.directionArrow.style.transform = 'rotate(' + (shipAngle - player.yaw) + 'rad)';
      root.classList.toggle('walkingHome', returning);
      root.classList.toggle('walkingPin', !!pin);
      root.classList.toggle('cutting', !remote && drillActive && !returning && oxygen > 25);
      setHudText(ui.readoutLabel, pin ? 'GUIDED WALK' : returning ? 'RETURN ROUTE' : phase === 'surface' ? 'SURVEY TARGET' : 'FLIGHT');
      setHudText(ui.directionRange, shipD.toFixed(1) + ' m');
      root.classList.toggle('transit',phase!=='surface');
      root.classList.toggle('orbitRetry',orbitRetry);
      setHudText(boardIcon, shipWalk ? '■' : phase === 'surface' && shipD <= 2.9 ? '⇧' : '↗');
      if (phase === 'descent') {
        setHudText(ui.phase, `${worldLabel} · LANDING`);
        setHudText(ui.targetName, 'DESCENT');
        if (!orbitRetry) setHudText(ui.targetCopy, 'Touchdown sequence · tap abort to return to orbit');
        setHudText(ui.range, 'ALTITUDE ' + altitudeLabel);
        setHudText(ui.aim, '');
        ui.meter.style.width = Math.min(100, clock / touchdown * 100) + '%';
        ui.scan.disabled = true;
        ui.drill.disabled = true;
        ui.board.disabled = false;
        setHudText(boardLabel, 'ABORT DESCENT');
        setHudText(ui.help, 'Descent to ' + siteName + ' · tap Abort descent to return to orbit.');
      } else if (phase === 'abort') {
        setHudText(ui.phase, 'RETURNING TO ORBIT');
        setHudText(ui.targetName, 'LANDING ABORTED');
        if (!orbitRetry) setHudText(ui.targetCopy, 'Ship ascent in progress');
        setHudText(ui.range, 'ALTITUDE ' + altitudeLabel);
        setHudText(ui.aim, 'ABORT');
        ui.meter.style.width = Math.min(100, (1-clock/Math.max(.001,abortStart))*100) + '%';
        ui.scan.disabled = true;
        ui.drill.disabled = true;
        ui.board.disabled = true;
        setHudText(ui.help, 'Returning to orbit.');
      } else if (phase === 'egress' || (phase === 'ascent' && phaseTime<rampWalk.duration)) {
        const boarding=phase==='ascent';
        setHudText(ui.phase, boarding?`${worldLabel} · BOARDING`:`${worldLabel} · TOUCHDOWN`);
        setHudText(ui.targetName, boarding?'BOARDING LANDER':'DISEMBARKING');
        if (!orbitRetry) setHudText(ui.targetCopy, boarding?'Preparing for lift-off':'Leaving the lander.');
        setHudText(ui.range, siteName.toUpperCase());
        setHudText(ui.aim, '');
        ui.meter.style.width=100*clamp(phaseTime/rampWalk.duration,0,1)+'%';
        ui.scan.disabled=ui.drill.disabled=ui.board.disabled=true;
        setHudText(ui.help, '');
      } else if (phase === 'ascent') {
        setHudText(ui.phase, `${worldLabel} · LIFT-OFF`);
        setHudText(ui.targetName, 'CARGO SECURED');
        if (!orbitRetry) setHudText(ui.targetCopy, clay + ` ${resource} unit` + (clay === 1 ? '' : 's') + ' aboard');
        setHudText(ui.range, 'ALTITUDE ' + altitudeLabel);
        setHudText(ui.aim, 'ASCENT');
        ui.meter.style.width = Math.min(100, (1-clock/touchdown)*100) + '%';
        ui.scan.disabled = true;
        ui.drill.disabled = true;
        ui.board.disabled = true;
        setHudText(ui.help, 'Lifting off from ' + siteName + '.');
      } else {
        setHudText(ui.phase, `${worldLabel} · SURFACE`);
        if (returning) {
          setHudText(ui.targetName, pin ? 'WALK TO PIN' : 'LANDER');
          setHudText(ui.aim, manualReturn ? 'RETURN' : shipWalk ? (drillDeployWeight > 0 ? 'STOWING' : 'GUIDED') : 'READY');
          setHudText(ui.targetCopy, manualReturn ? 'Follow the ship arrow or select Walk to ship.'
            : oxygen <= 10 ? (shipWalk ? 'Oxygen reserve. Returning to the ship.' : 'Oxygen reserve. Board when ready.')
            : oxygen <= 25 ? 'Oxygen low. Continue to the ship soon.'
              : shipWalk ? 'Move or look to take control.'
                : pendingFlight ? 'Board to start the flight.'
                : clay ? `${capitalResource} secured. Board to return to orbit.`
                  : mined >= deposit.total ? 'Seam depleted. Board to return to orbit.' : 'Return to orbit when ready.');
          setHudText(ui.help, manualReturn ? 'Press Enter to resume the guided walk.'
            : oxygen <= 10
            ? shipWalk ? 'Reserve protected. Use movement keys or Escape to stop walking.' : 'Reserve protected. Board at the ramp when ready.'
            : shipWalk ? 'Use movement keys or Escape to stop walking.' : 'Press Enter to board and lift off.');
          setHudText(boardLabel, manualReturn ? 'WALK TO SHIP' : shipWalk ? 'STOP WALKING' : pendingFlight ? 'BOARD · '+pendingFlight.name : 'BOARD & LIFT OFF');
          ui.scan.disabled = ui.drill.disabled = true;
          ui.board.disabled = false;
          const fill = manualReturn ? '0%' : shipWalk ? Math.floor(100 * shipWalk.progress / shipWalk.total) + '%' : '100%';
          if (ui.meter.style.width !== fill) ui.meter.style.width = fill;
          return;
        }
        setHudText(ui.targetName, scanned
          ? (mined >= deposit.total ? `${cargoLabel} SEAM · DEPLETED` : isCinder ? `OCHRE ${cargoLabel} SEAM` : (remote?cargoLabel+' SEAM':`${cargoLabel}-BEARING OUTCROP`))
          : scanActive ? 'SURFACE SCAN' : 'UNSCANNED ' + targetShortName);
        // Keep distance, aim and the enabled action in agreement. Only
        // contact time fills the drill meter. Raising the tool earns no clay.
        const left = deposit.total - mined;
        const progress = Math.min(100, Math.floor(drillTime / contactSeconds * 100));
        const action = scanActive ? Math.floor(100 * scanTime / scanSeconds) + '%' : !left ? 'DEPLETED' : scanned && clay >= 3 ? 'FULL' : !aligned ? 'ALIGN'
          : !inReach ? 'CLOSER' : !drillActive ? 'AIM ✓'
          : !drillTime ? 'BRACING' : progress + '%';
        const instruction = oxygen <= 25 ? 'Oxygen low. Return to the ship soon.'
          : scanActive ? 'Reading the mineral layers…'
          : !left ? 'Seam depleted. Return to the ship.'
          : scanned && clay >= 3 ? 'Cargo full. Return to the ship.'
          : !scanned && !aligned ? ((deposit.x-player.x)*Math.cos(player.yaw)+(deposit.z-player.z)*Math.sin(player.yaw) < 0
            ? '← Turn left to face the target.' : 'Turn right to face the target. →')
          : !scanned ? !inReach ? 'Move within 15 m to scan.' : 'Target aligned. Scan once.'
          : (drillActive || (localCargo && mined)) ? left + ' recoverable'
          : left + ' recoverable · ' +
            (!inRange ? 'move within 4.35 m' : !inAim ? 'face the marker'
              : 'hold to drill');
        // The compact layout only has room for the bearing and range.
        const turnLeft = (deposit.x-player.x)*Math.cos(player.yaw)+(deposit.z-player.z)*Math.sin(player.yaw) < 0;
        setHudText(ui.aim, locating && !aligned ? turnLeft ? '← LEFT' : 'RIGHT →' : action);
        if (!orbitRetry) setHudText(ui.targetCopy, instruction);
        const fill = scanActive ? Math.min(100, Math.floor(scanTime / scanSeconds * 100)) : (drillActive ? progress : 0);
        if (ui.meter.style.width !== fill + '%') ui.meter.style.width = fill + '%';
        ui.scan.disabled = !canLocate && (oxygen <= 10 || scanActive || scanned || !inReach || !aligned);
        ui.drill.disabled = oxygen <= 10 || !scanned || !ready;
        ui.board.disabled = false;
        setHudText(boardLabel, shipD <= 2.9 ? 'BOARD & LIFT OFF' : 'WALK TO SHIP');
        setHudText(ui.help, oxygen <= 25 ? 'Oxygen low · return to the ship soon.'
          : clay >= 3 || mined >= deposit.total
            ? 'Select Walk to ship for a guided return. At the ramp, select Board & lift off.'
            : scanned
              ? 'W/S move · A/D strafe · Q/E or ←/→ turn · drag to aim · hold Space to drill. Return to ship when ready.'
                : scanActive ? 'Keep facing the target · R opens the field report.'
                  : 'Walk to the ' + depositNoun + ' · turn to aim · scan with F · drag to look.');
      }
      if (orbitRetry) {
        setHudText(ui.targetCopy, 'Cannot save orbit. Free storage and retry. Cargo is safe.');
        setHudText(ui.help, 'Retry the return to orbit with Enter or the button below.');
        ui.board.disabled = false;
        setHudText(boardLabel, 'RETRY RETURN TO ORBIT');
      }
    }

    const shadowPlaneNormal = new T.Vector3(0, 0, 1);
    const shadowNormal = new T.Vector3();
    function updateAvatarAndShadows() {
      const floor = floorAt(player.x, player.z);
      avatar.position.set(player.x, floor, player.z);
      // The rig faces local -Z. Three.js rotates that vector toward +X with a negative Y angle.
      avatar.rotation.y = -player.yaw;
      // The solid door hides the astronaut. Keep the rig inside the
      // tunnel until the last frame of closure, including saved returns.
      avatar.visible = phase === 'surface' || (phase==='egress' || phase==='ascent') &&
        !!rampWalk && rampPivot.userData.open>0;
      depositRoot.position.y = heightAt(deposit.x, deposit.z);
      ship.position.x = shipAt.x;
      ship.position.z = shipAt.z;
      ship.position.y = heightAt(shipAt.x, shipAt.z) + lift;
      updateEngines();
      padProjection.x=shipAt.x-ship.position.y*solarX;
      padProjection.y=shipAt.z-ship.position.y*solarZ;
      padLight.set(1-smoothRamp(lift/24),1-smoothRamp(lift/2.5));
    }

    function checkpoint(dt, force = false) {
      if (phase !== 'surface') return;
      checkpointTime += dt;
      const moved = Math.hypot(player.x - checkpointX, player.z - checkpointZ) > 0.45 || Math.abs(wrapAngle(player.yaw - checkpointYaw)) > 0.22;
      const reserve = oxygen <= 10 && (field.oxygen ?? 100) > 10;
      if (!force && (!moved && !reserve || checkpointTime < 0.7)) return;
      checkpointTime = 0;
      const patch = positionPatch();
      if (poseKey(patch) === savedPoseKey) {
        checkpointX = player.x;
        checkpointZ = player.z;
        checkpointYaw = player.yaw;
        return;
      }
      if (commit(patch)) {
        checkpointX = player.x;
        checkpointZ = player.z;
        checkpointYaw = player.yaw;
      } else {
        showMessage('Position save failed. The local route is still active.');
      }
    }

    function tryLeave(aborted) {
      const planned = pendingFlight;
      const result = leave(aborted);
      if (result === false) {
        // The abort or lift-off is already saved. Never replace it with
        // a touchdown or retry a failed storage write on every frame.
        orbitRetry = true;
        showMessage('Cannot save orbit. Free storage and retry.');
        return false;
      }
      leaving = true;
      if(planned&&!aborted){pendingFlight=null;planned.go()}
      return true;
    }

    // The ramp runs along world +X. Its walking surface is separate
    // from the ground mesh so the terrain never rises with the door.
    function floorAt(x,z){
      const u=x-shipAt.x;
      if(u>=.74 && u<4.3 && Math.abs(z-shipAt.z)<.77){
        if(u<2.07)return sillHeight(u);
        return Math.max(0,1.02-.98*clamp((u-2.07)/2.08,0,1)-Math.max(0,u-4.15)*.27);
      }
      // Walk and project onto the rendered triangles. Only queries well
      // outside the walkable square need the analytic extension.
      return Math.max(Math.abs(x),Math.abs(z))<terrainSize*.5 ? meshHeight(x,z) : heightAt(x,z);
    }
    // Build a short path once. For rear boarding, walk around the hull
    // to the foot of the ramp before turning in towards the hatch.
    function planWalk(boarding){
      let length=0;
      const path=[];
      function point(x,z){
        const last=path[path.length-1];
        if(last){
          const step=Math.hypot(x-last.x,z-last.z);
          if(step<.001)return;
          length+=step;
        }
        path.push({x,z,length});
      }
      // Stop inside the transfer tunnel with the pack clear of both doors.
      const hatch=shipAt.x+1.25;
      if(boarding){
        boardEye.copy(camera.position);
        const centre=focusPoint.set(player.x,floorAt(player.x,player.z)+1.14,player.z);
        camera.getWorldDirection(boardOffset);
        boardOffset.multiplyScalar(boardEye.distanceTo(centre)).add(boardEye).sub(centre);
        point(player.x,player.z);
        const x=player.x-shipAt.x,z=player.z-shipAt.z;
        if(x>1.9 && Math.abs(z)<.77){
          point(player.x-.15,shipAt.z);
        }else{
          const angle=Math.atan2(z,x);
          const side=Math.sign(angle)||1;
          const a=side*Math.max(Math.abs(angle),.55);
          const count=Math.ceil((Math.abs(a)-.32)/.27);
          for(let i=0;i<=count;i++){
            const b=lerp(a,side*.32,i/count);
            const radius=lerp(3.98,4.85,smoothRamp((.97-Math.abs(b))/.65));
            point(shipAt.x+Math.cos(b)*radius,shipAt.z+Math.sin(b)*radius);
          }
          point(1.76,shipAt.z-side*.03);
          point(1.1,shipAt.z);
        }
        point(hatch,shipAt.z);
      }else{
        point(hatch,shipAt.z);
        point(1.06,shipAt.z);
        point(1.44,shipAt.z-.19);
        point(1.57,shipAt.z-.54);
        point(1.57,.53);
        point(1.43,.18);
        point(1.09,0);
        point(0,0);
      }
      const start=boarding?0:.86,end=start+length/1.47+.18;
      rampWalk={path,length,start,end,duration:end+(boarding?.88:.42),boarding,
        angle:Math.atan2(boardEye.z-player.z,boardEye.x-player.x),
        radius:Math.hypot(boardEye.z-player.z,boardEye.x-player.x)};
      if(boarding){
        // Start on the same side of the hull as the walking route.
        // The shortest turn to the hatch view can pass through the
        // lander. Unwrap around the outward direction at the player,
        // then follow the longer walk before settling onto the ramp.
        const away=Math.atan2(player.z-shipAt.z,player.x-shipAt.x);
        rampWalk.angle=away+wrapAngle(rampWalk.angle-away);
        rampWalk.sweep=Math.min(end,Math.max(2.6,end-2.2));
      }
      walkWeight=0;
      if(!boarding){
        player.x=hatch;
        player.z=shipAt.z;
        player.yaw=Math.PI/2;
      }
    }
    function walkPoint(at){
      const path=rampWalk.path;
      let i=1;
      while(i<path.length-1 && path[i].length<at)i++;
      const p=path[i-1],q=path[i];
      const u=clamp((at-p.length)/(q.length-p.length),0,1);
      return {x:lerp(p.x,q.x,u),z:lerp(p.z,q.z,u)};
    }
    function walkRamp(dt){
      const {start,end,length,boarding}=rampWalk;
      const elapsed=clamp(phaseTime-start,0,end-start);
      const ease=.18;
      const distance=elapsed<ease?elapsed**2/(2*ease):elapsed>end-start-ease?
        length/1.47-(end-start-elapsed)**2/(2*ease):elapsed-ease/2;
      const at=distance*1.47, p=walkPoint(at), next=walkPoint(at+.32);
      const dx=p.x-player.x,dz=p.z-player.z;
      const moved=Math.hypot(dx,dz);
      player.x=p.x;
      player.z=p.z;
      let heading=boarding?-Math.PI/2:Math.atan2(deposit.x-p.x,p.z-deposit.z);
      if(at<length-.02 && (boarding || at<length-1.45))heading=Math.atan2(next.x-p.x,p.z-next.z);
      player.yaw+=clamp(wrapAngle(heading-player.yaw),-dt*4,dt*4);
      walkWeight=dt?clamp(moved/(dt*1.47),0,1):0;
      if(moved>.00001){
        walkForward=(dx*Math.sin(player.yaw)-dz*Math.cos(player.yaw))/moved;
        walkRight=(dx*Math.cos(player.yaw)+dz*Math.sin(player.yaw))/moved;
      }
    }
    function runPhase(dt) {
      if (orbitRetry) return;
      phaseTime+=dt;
      if(phase==='descent' && phaseTime>=touchdown){
        phaseTime=touchdown;
        descentRetry-=dt;
        if(descentRetry<=0){
          if(commit({phase:'egress'})){
            if(ui.message.textContent===touchdownFailure){
              messageTime=0;
              ui.message.classList.remove('is-visible');
            }
            const landingOxygen = field.oxygen === undefined || field.oxygen === null || field.oxygen === ''
              ? NaN : Number(field.oxygen);
            oxygen = Number.isFinite(landingOxygen) ? clamp(landingOxygen, 0, 100) : 100;
            oxygenReserveActive = oxygen <= 10;
            oxygenReturnStarted = false;
            updateOxygenDisplay();
            releaseBasin();
            phase='egress';
            phaseTime=0;
            planWalk(false);
          }else{
            descentRetry=1.4;
            showMessage(touchdownFailure);
          }
        }
      }
      if(phase==='egress'||phase==='ascent'){
        if(phaseTime<=rampWalk.duration)walkRamp(dt);
        if(phase==='egress' && phaseTime>=rampWalk.duration){
          descentRetry-=dt;
          if(descentRetry<=0 && setSurface())rampWalk=null;
        }
      }
      clock=phase==='descent'?phaseTime:phase==='abort'?Math.max(0,abortStart-Math.max(0,phaseTime-.35)*1.5):
        phase==='ascent'?Math.max(0,touchdown-Math.max(0,phaseTime-rampWalk.duration)*1.25):touchdown;
      if(clock===0 && (phase==='abort'||phase==='ascent')){
        releaseAll();
        tryLeave(phase==='abort');
        if(leaving)return;
      }
      // Time-compressed descent. Join the two profiles at 32 m with
      // matching vertical velocity. Reverse the same track for ascent.
      if(clock<approachEnd){
        const u=clamp((clock-entry)/(approachEnd-entry),0,1);
        const handoff=coreWorld?Math.min(880,coreRadiusKm*810):body===111955?196:880;
        const logRange=Math.log(handoff/32);
        const progress=smoothRamp(u)+u*u*(u-1)*1.85*(approachEnd-entry)/((touchdown-approachEnd)*logRange);
        lift=handoff*Math.exp(-logRange*progress);
      }else lift=32*Math.pow(1-clamp((clock-approachEnd)/(touchdown-approachEnd),0,1),1.85);
      const open=phase==='surface'?1:phase==='egress'?smoothRamp(phaseTime/.82):
        phase==='ascent'?1-smoothRamp((phaseTime-rampWalk.end)/.82):0;
      if(assembled&&(phase!=='surface'||phaseTime<=dt))setRamp(open);
    }

    // Use the orbital part of the descent to link the surface shaders.
    // Advance this queue only on game frames. No timers, extra draws,
    // offscreen buffers or work after a cancelled landing.
    function* prepareLanding(){
      const list=[],maps=new Set(),bounds=new Set(),variants=new Set();
      const programs=renderer.extensions.has('KHR_parallel_shader_compile')?renderer.info.programs:null;
      const linked=[];
      function collect(o){
        // Include the instanced grip strips behind the closed hatch.
        if((!o.visible&&o!==rampTreads)||o===basin)return;
        if(o.isMesh){
          const m=o.material,g=o.geometry;
          const key=m.id+'/'+!!o.isInstancedMesh+'/'+!!o.instanceColor;
          if(!variants.has(key)){
            variants.add(key);
            list.push(o);
            for(const map of [m.map,m.bumpMap,m.aoMap,m.alphaMap])if(map)maps.add(map);
          }
          // The mobile shadow plane bends over the ramp before its first
          // draw. Keep its original depth sort after that deformation.
          if(o.frustumCulled&&g.boundingSphere===null&&(!mobile||o!==cast))bounds.add(g);
        }
        for(const child of o.children)collect(child);
      }
      // Queue the hull and terrain first. The avatar and its projected
      // shadow are hidden during approach. Prepare their actual material
      // variants last, before the hatch opens, without drawing them.
      for(const child of scene.children)if(child!==avatar&&child!==cast)collect(child);
      // Keep the smaller mobile queue when linking would block.
      if(!mobile||programs){
        collect(avatar);
        collect(cast);
      }
      maps.add(visorEnvironment);
      const batch={traverseVisible(){},traverse(visit){visit(current)}};
      let current;
      function compile(part){
        current=part;
        const first=programs?.length;
        renderer.compile(batch,camera,scene);
        if(programs)for(let i=first;i<programs.length;i++)linked.push(programs[i]);
      }
      for(const part of list){
        compile(part);
        yield;
      }
      for(const map of maps){
        renderer.initTexture(map);
        yield;
      }
      for(const g of bounds){
        if(g.boundingSphere===null)g.computeBoundingSphere();
        yield;
      }
      // Keep the optional tile ahead of location lookups even if it
      // arrives late. Three caches both uniforms and attributes on first
      // use. Only inspect programs linked here and ready without a wait.
      let tileReady=false;
      for(let i=0; !tileReady||i<linked.length;){
        if(!tileReady&&basin){
          compile(basin);
          yield;
          renderer.initTexture(basin.material.map);
          basin.geometry.computeBoundingSphere();
          tileReady=true;
          yield;
        }else if(i<linked.length){
          if(renderer.info.programs!==programs)return;
          const program=linked[i++];
          if(program.program&&program.isReady())program.getUniforms();
          yield;
        }else yield false;
      }
    }
    function advanceLanding(){
      if(!landingWork||renderer.getContext().isContextLost())return;
      const mapping=renderer.toneMapping;
      try{
        renderer.toneMapping=T.ACESFilmicToneMapping;
        const deadline=performance.now()+2;
        for(let n=0;n<6&&performance.now()<deadline;n++){
          const step=landingWork.next();
          if(step.done){landingWork=null;break}
          if(step.value===false)break;
        }
      }finally{renderer.toneMapping=mapping}
    }

    function go(x, z) {
      if (body !== 301 || !options.sunline || phase !== 'surface' || disposed || leaving) return false;
      const pin = { x: Number(x), z: Number(z) };
      if (!Number.isFinite(pin.x) || !Number.isFinite(pin.z)) {
        showMessage('Sunline route is not available.');
        return false;
      }
      const plan = planPinWalk(pin);
      if (!plan.route || !plan.route.length) {
        showMessage(plan.error === 'Low O₂ for trip'
          ? 'Oxygen is too low for the Sunline route.'
          : 'No clear route to the Sunline relay.');
        return false;
      }
      startGuidedWalk(plan.route, pin);
      return true;
    }

    function updateSunline(dt) {
      if (!sunline) return;
      sunline.tick({
        phase,
        oxygen,
        walking: !!shipWalk,
        busy: phase !== 'surface' || scanActive || drillActive || !!pendingFlight ||
          courseMapOpen || relayOpen || ui.fieldDialog.open || leaving,
        dt
      });
    }

    function frame(dt) {
      if (disposed || leaving) return;
      if (courseMapOpen || relayOpen || ui.fieldDialog.open) {
        if(optics?.open)optics.draw();
        return;
      }
      dt = clamp(Number(dt) || 0, 0, 0.06);
      // A failed build must never advance the saved landing. The player
      // can retry Abort even if the first write was refused.
      if(!assembled&&phase==='descent'){
        // The lander takes one construction step per frame. Keep a slow
        // build from using up the time reserved for its departure shot.
        dt=Math.min(dt,1/30);
        if(buildFailed||phaseTime+dt>=entry)dt=0;
      }
      runPhase(dt);
      if(assembled&&phase!=='surface')jetState.x+=dt;
      if(basin)mappedFor=Math.min(.24,mappedFor+dt);
      if (leaving) return;
      if (phase === 'surface') {
        updatePlayer(dt);
        paintOutpost?.();
        updatePebbles(player.x,player.z);
        if (scanActive) {
          const target = facingDeposit();
          if (target.distance <= 15 && target.angle <= scanLimit) {
            scanTime += dt;
            if (scanTime >= scanSeconds) {
              const ok = commit(Object.assign({ scanned: true }, positionPatch()));
              scanActive = false;
              if (ok) {
                scanned = true;
                updateDepositVisual();
                const bearing = Math.atan2(deposit.x - player.x, player.z - deposit.z) - player.yaw;
                suit?.scan?.(true, clamp(Math.sin(bearing), -.5, .5));
                showMessage(freeExploreEnabled()
                  ? 'Scan complete. ' + capitalResource + ' detected.'
                  : (remote?'Scan complete. '+capitalResource+' detected at ':`Scan complete. Hydrated ${resource} detected at `) + siteName + '.');
              } else {
                scanTime = 0;
                showMessage(isCinder ? 'Scan save failed. The ' + depositNoun + ' remains unscanned.'
                  : 'Scan save failed. The outcrop remains unscanned.');
              }
            }
          } else {
            scanActive = false;
            scanTime = 0;
          }
        }
        checkpoint(dt);
      }
      if(phase!=='descent'||clock>=entry)landingWork=null;
      if(clock<entry && options.approach){
        if(landingWork)advanceLanding();
        // Match the orbital camera's normalised altitude curve.
        const opacity=smoothRamp((clock/entry-1.19/2.65)/(.31/2.65));
        const covered=assembled&&clock>separationStart&&opacity===1;
        const km=options.approach(clock/entry,solar,covered);
        if(assembled)drawApproachLander(km,opacity);
        altitudeLabel=km>=1?km.toFixed(km<10?1:0)+' km':(km*1000).toFixed(0)+' m';
        updateHud(dt);
        updateSunline(dt);
        return;
      }
      altitudeLabel=lift.toFixed(0)+' m';
      if(phase!=='surface')setHaze();
      if(phase==='ascent')prepareAscentBasin();
      if(bootTrail&&phase==='ascent'&&lift>12)bootTrail.marks.visible=false;
      updateAvatarAndShadows();
      updateDrill(dt);
      updateDepositBreakup(dt);
      if(avatar.visible)shadeSuit();
      projectSuit();
      updateSparks(dt);

      updateCamera(dt);
      sunline?.compose(camera);
      skyMat.uniforms.galeMix.value=basin&&lift>24?smoothRamp((camera.position.y-45)/295):0;
      skyDome.position.copy(camera.position);
      updateHud(dt);
      updateSunline(dt);
      drawSurface();
    }

    function drawSurface(){
      // The expedition shares the parent renderer. Clear its color and depth buffers
      // because the parent keeps autoClear disabled during this scene.
      renderer.clear(true, true, true);
      // Keep HDR highlights on suit fabric below clipping. Leave the
      // Build 410 renderer exactly as it was for flight and the cabin.
      const mapping=renderer.toneMapping, exposure=renderer.toneMappingExposure;
      try{
        renderer.toneMapping=T.ACESFilmicToneMapping;
        renderer.toneMappingExposure=1.04;
        renderer.render(scene,camera);
      }finally{
        renderer.toneMapping=mapping;
        renderer.toneMappingExposure=exposure;
      }
    }

    function resetInput(keepRoute = false) {
      releaseAll(keepRoute, false);
      saveSurfacePose();
      suit?.interrupt();
    }

    function dispose() {
      if (disposed) return;
      disposed = true;
      landingWork=null;
      releaseBasin();
      releaseAll();
      if(courseMapOpen)createMars.closeChart();
      if (relayOpen) createMars.closeRelay?.();
      relayOpen = false;
      if (ui.fieldDialog.open) ui.fieldDialog.close();
      if (sunlineHardware) sunlineHardware.dispose();
      if (sunline) {
        sunline.dispose();
        sunline = null;
      }
      suit?.dispose();
      for (const entry of listeners) entry[0].removeEventListener(entry[1], entry[2], entry[3]);
      listeners.length = 0;
      ui.scan.removeEventListener('click', beginScan);
      ui.board.removeEventListener('click', useBoardButton);
      ui.drill.removeEventListener('pointerup', drillPointerEnd);
      ui.drill.removeEventListener('pointercancel', drillPointerEnd);
      ui.drill.removeEventListener('lostpointercapture', drillPointerEnd);
      if (root.parentNode) root.parentNode.removeChild(root);
      if (style.parentNode) style.parentNode.removeChild(style);
      scene.traverse(o=>{if(o.isInstancedMesh)o.dispose()});
      for (const item of geometries) item.dispose();
      for (const item of materials) item.dispose();
      for (const item of textures) item.dispose();
      geometries.clear();
      materials.clear();
      textures.clear();
      scene.clear();
    }

    // Set touchdown pose at the supplied local origin. The ship marker stays in view behind the player.
    if (phase === 'descent') {
      player.x = Number(field.x) || 0;
      player.z = Number(field.z) || 0;
      player.yaw = Number.isFinite(Number(field.yaw)) ? Number(field.yaw) : defaultSiteYaw;
      checkpointYaw = player.yaw;
    } else if (phase === 'surface' && player.x === 0 && player.z === 0 && !scanned && !mined) {
      // Start a new field with a clear line to the outcrop and the ship marker at the left.
      if (isCinder) {
        const hasSiteYaw = field.yaw !== undefined && field.yaw !== null && field.yaw !== '' && Number.isFinite(Number(field.yaw));
        player.yaw = hasSiteYaw ? Number(field.yaw) : defaultSiteYaw;
      } else {
        player.yaw = Number.isFinite(Number(field.yaw)) && Number(field.yaw) !== 0 ? Number(field.yaw) : 0.72;
      }
      checkpointYaw = player.yaw;
    }
    if(phase==='descent'||phase==='ascent'||phase==='abort')requestBasin();
    if(phase==='egress')planWalk(false);
    if(phase==='ascent'){
      phase='surface';
      updateCamera(0);
      phase='ascent';
      planWalk(true);
    }
    updateDepositVisual();
    updateCargoVisual();
    if(phase==='descent'&&options.approach)landingWork=prepareLanding();
    updateHud(0);
    if (phase === 'surface' && oxygen <= 10) startOxygenReturn();
    if (phase === 'surface' && !scanned && !freeExploreEnabled()) showMessage('Touchdown at ' + siteName + '. Survey the ' + depositNoun + '.', true);
    if (phase === 'ascent') showMessage('Continuing lift-off from ' + siteName + '.');

    if (body === 301 && options.sunline) {
      sunline = mountSunline({
        T, scene, root, ui, player,
        ground(x, z) { return floorAt(x, z); },
        options, saveSurfacePose, releaseAll, showMessage, go,
        transfer() {
          if (disposed || leaving || phase !== 'surface' || oxygen <= 10) return false;
          if (!options.sunline.transfer(positionPatch())) return false;
          oxygen = field.oxygen;
          noteSavedPose(positionPatch());
          updateOxygenDisplay();
          return true;
        }
      });
    }

    // Give the landing queue time to link the hull shaders before the
    // first draw. The orbital camera and the descent clock keep moving.
    if(split)separationStart=Math.min(entry-.15,Math.max(separationStart,clock+.18));
    assembled=true;
    return handle;
  }

  window.createMars = createMars;
})();
