// Packed rest-space skin. The skeleton has world-aligned rest axes.
// The Blender source contains the original bone roll and the full materials.
function makePembroke(T,buffer,limit=36000,palette=null){
 const header=new DataView(buffer)
 if(header.getUint32(0)!==0x50453031)throw Error('Unexpected companion mesh')
 const length=header.getUint32(4,true),base=length+8
 const doc=JSON.parse(new TextDecoder().decode(new Uint8Array(buffer,8,length)))
 if(doc.bytes!==buffer.byteLength-base)throw Error('Incomplete companion mesh')
 const dog=new T.Group(),byName=Object.create(null)
 dog.name='Pembroke'
 const joints=doc.bones.map(([name])=>{const b=new T.Bone();b.name=name;byName[name]=b;return b})
 const origin=doc.bones.map(q=>new T.Vector3(q[2],q[3],q[4]))
 doc.bones.forEach(([,parent],i)=>{
  const joint=joints[i]
  joint.position.copy(origin[i])
  if(parent>=0)joint.position.sub(origin[parent])
  ;(joints[parent]||dog).add(joint)
  joint.userData.start=origin[i]
  joint.userData.bind=joint.position.clone()
 })
 dog.updateMatrixWorld(true)
 const bones=new T.Skeleton(joints)
 const stats=dog.userData.stats={sourceParts:doc.parts,parts:doc.groups.length,joints:joints.length,triangles:0,bytes:buffer.byteLength}
 let body
 const grey=new T.MeshStandardMaterial({color:0xb0b2ae,roughness:.82})
 const materials=new Map(),box=new T.Box3()
 for(const [name,num,count,offset] of doc.groups){
  const geo=new T.BufferGeometry()
  let ptr=base+offset
  const get=(Type,n)=>{const v=new Type(buffer,ptr,n);ptr+=n*Type.BYTES_PER_ELEMENT;return v}
  const pos=get(Int16Array,3*num),normal=get(Int8Array,3*num),color=get(Uint8Array,3*num)
  const coordinates=new Float32Array(pos.length),dye=new Float32Array(pos.length)
  for(let i=0;i<pos.length;i++){coordinates[i]=pos[i]/55000;dye[i]=(color[i]/255)**2}
  geo.setAttribute('position',new T.BufferAttribute(coordinates,3))
  geo.setAttribute('normal',new T.BufferAttribute(normal,3,true))
  geo.setAttribute('color',new T.BufferAttribute(dye,3))
  geo.setAttribute('skinIndex',new T.BufferAttribute(get(Uint8Array,num*4),4))
  geo.setAttribute('skinWeight',new T.BufferAttribute(get(Uint8Array,num*4),4,true))
  geo.setIndex(new T.BufferAttribute(get(Uint16Array,count),1))
  geo.computeBoundingBox();box.union(geo.boundingBox)
  const mat=new T.MeshStandardMaterial({name,roughness:({Coat:.84,Cornea:.17,Nose:.32,Detail:.7})[name],vertexColors:true})
  const mesh=new T.SkinnedMesh(geo,mat)
  mesh.bind(bones,new T.Matrix4());mesh.name=name;mesh.castShadow=mesh.receiveShadow=true
  mesh.frustumCulled=false
  dog.add(mesh);materials.set(mesh,mat)
  if(name==='Coat')body=mesh
  stats.triangles+=count/3
 }
 if(!body)throw Error('No coat in the companion model')
 stats.min=box.min.toArray();stats.max=box.max.toArray()
 if(palette)pembrokeDyes(T,dog,doc.tracks,palette)
 const undercoat=limit?pembrokeUndercoat(T,body.material):null
 const fibres=limit?groomStudy(T,dog,limit):null
 if(fibres){
  fibres.frustumCulled=false
  if(!fibres.isSkinnedMesh)throw Error('Unbound coat')
 }
 const gait=pembrokeMotion(T,dog,byName)
 const eyes=pembrokeEyes(dog,buffer,base,doc.tracks)
 function animate(phase,moving=1,clock=phase,attention=0,turn=attention,legs=true){
  const t=clock%13.8
  const blink=blinkAmount(t-2.37)+blinkAmount(t-6.19)+blinkAmount(t-6.52)+blinkAmount(t-10.92)
  const gaze=(1-attention)*(.27*Math.sin(clock*1.21+.58)+.19*Math.sin(clock*3.17))+turn*.83
  eyes.set(blink*(1-attention),gaze)
  return gait(phase,moving,clock,attention,turn,legs)
 }
 Object.assign(animate,gait)
 let disposed=false
 function dispose(){
  if(disposed)return
  dog.removeFromParent()
  for(const [m,mat]of materials){m.geometry.dispose();mat.dispose()}
  undercoat?.dispose()
  grey.dispose()
  if(fibres){fibres.geometry.dispose();fibres.material.dispose()}
  bones.dispose()
  disposed=true
 }
 function clay(on){
  if(fibres)fibres.visible=!on
  for(const [m,mat]of materials)m.material=on?grey:mat
 }
 return {dog,body,materials,stats,joints,bones,byName,box,fibres,undercoat,eyes,animate,dispose,clay}
}

function pembrokeMotion(T,dog,b){
 const tau=2*Math.PI,V=T.Vector3,Q=T.Quaternion
 const chains=[]
 for(const side of ['L','R'])for(const kind of ['fore','hind']){
  const fore=kind==='fore',left=side==='L',sign=left?1:-1
  const [upper,lower,paw]=['upper','lower','paw'].map(part=>b[kind+'_'+part+'.'+side])
  const A=upper.userData.start,B=lower.userData.start,C=paw.userData.start
  const U=B.clone().sub(A),D=C.clone().sub(B)
  const len1=U.length(),len2=D.length()
  // Four distinct contacts per stride. The hind foot precedes the
  // forefoot on the same side. Both feet pass under the shoulder.
  chains.push({upper,lower,paw,fore,sign,C,U:U.normalize(),D:D.normalize(),len1,len2,
   contact:C.clone(),lead:(left?0:.5)+(fore?0:.18),phase:0,planted:false})
 }
 const h=new V(),k=new V(),d=new V(),side=new V(),end=new V(),axis=new V(),foot=new V(),local=new V()
 const parentQ=new Q(),q=new Q(),delta=new Q(),bodyInverse=new T.Matrix4(),global=new T.Matrix4()
 const stance=.63,travel=.193
 function matrix(bone){
  global.multiplyMatrices(bodyInverse,bone.matrixWorld)
 }
 function orient(bone,target){
  matrix(bone.parent)
  parentQ.setFromRotationMatrix(global).invert()
  bone.quaternion.copy(parentQ).multiply(target)
  bone.updateMatrixWorld(true)
 }
 function pose(phase,moving=1,clock=phase,attention=0,turn=attention,legs=true){
  const p=tau*phase,sw=Math.sin(p-.31)*moving,bob=Math.sin(2*p-.82)*moving
  const breath=Math.sin(tau*.39*clock)
  const pelvis=b.pelvis
  pelvis.position.copy(pelvis.userData.bind)
  pelvis.position.x+=.0054*sw
  pelvis.position.y+=.0031*bob-.005*moving
  pelvis.rotation.set(.007*bob,-.026*sw,-.018*sw)
  b.spine_01.rotation.set(.005*breath,.023*sw,.008*sw)
  b.spine_02.rotation.set(-.0065*breath+.005*bob,.027*sw,.017*sw)
  b.neck.rotation.set(-.011*breath+.025*moving,-.011*sw,-.008*sw)
  const look=Math.sin(clock*1.21)*.054*(1-attention)+turn*.46
  b.head.rotation.set(.026*bob+.01*breath-.14*attention,look-.014*sw,.018*Math.sin(clock*1.95)+attention*.085)
  const twitch=Math.pow(.5+.5*Math.cos(clock*2.1-.3),34)
  b['ear.L'].rotation.set(-.046*twitch+.02*bob,.075*twitch,.068*twitch)
  b['ear.R'].rotation.set(-.021*breath+.018*bob,.032*sw,.028*sw)
  if(b['ear_tip.L'])b['ear_tip.L'].rotation.x=.07*twitch-.013*bob
  if(b['ear_tip.R'])b['ear_tip.R'].rotation.x=-.015*bob
  b.tail_01.rotation.set(-.068*breath,(.18+.19*attention)*Math.sin(clock*5.1)+.16*sw,0)
  b.tail_02.rotation.set(.045*breath,.18*Math.sin(clock*5.1-.72),0)
  dog.updateWorldMatrix(true,true)
  bodyInverse.copy(dog.matrixWorld).invert()
  if(!legs)return chains
  for(const c of chains){
   const {upper,lower,paw,fore,sign,C,U,D,len1,len2,lead}=c
   let u=(phase+lead)%1
   if(u<0)u++
   c.phase=u
   const t=Math.max(0,(u-stance)/(1-stance)),swing=t*t*(3-2*t),lift=Math.sin(Math.PI*t)**2*moving
   const z=(stance*.5-u+swing)*travel*moving
   end.copy(C);end.z+=z;end.y+=lift*(fore?.032:.030);end.x+=sign*.004*lift
   c.contact.copy(end)
   // Aim each two-link leg at a deck-space contact. A small scapula or
   // hip translation keeps both bone lengths constant at full extension.
   upper.position.copy(upper.userData.bind)
   upper.updateMatrixWorld(true)
   matrix(upper);h.setFromMatrixPosition(global)
   d.subVectors(end,h)
   let span=d.length()
   d.normalize()
   const reach=len1+len2-.0013
   if(span>reach){
    const diff=span-reach
    h.addScaledVector(d,diff)
    matrix(upper.parent)
    upper.position.copy(local.copy(h).applyMatrix4(global.invert()))
    span=reach
   }
   const along=(len1*len1-len2*len2+span*span)/(2*span)
   side.set(sign*.045,0,fore?-1:1)
   side.addScaledVector(d,-side.dot(d)).normalize()
   k.copy(h).addScaledVector(d,along).addScaledVector(side,Math.sqrt(Math.max(0,len1*len1-along*along)))
   orient(upper,q.setFromUnitVectors(U,axis.subVectors(k,h).normalize()))
   orient(lower,q.setFromUnitVectors(D,axis.subVectors(end,k).normalize()))
   const pitch=.38*lift*Math.cos(Math.PI*t)
   orient(paw,delta.setFromAxisAngle(foot.set(1,0,0),pitch))
  }
  return chains
 }
 pose.chains=chains;pose.travel=travel;pose.stance=stance
 return pose
}

// Deck gait for an externally moved dog. The caller sets dog position and yaw.
// The floor callback returns world-space Y for the given world-space X and Z.
function makeDeckGait(T,asset,height){
 if(!asset||!asset.dog||!asset.animate||!asset.animate.chains)throw Error('A Pembroke asset is required')
 if(typeof height!=='function')throw Error('A floor height function is required')
 const dog=asset.dog,chains=asset.animate.chains,V=T.Vector3,Q=T.Quaternion
 const body=asset.body,positions=body.geometry.attributes.position
 const stepLength=.18,bodyStride=.36,stance=.54,soleOffset=.047,contactLead=stepLength*stance*.5
 const up=new V(0,1,0),normal=new V(),forward=new V(),right=new V(),sample=new V(),localVelocity=new V()
 const root=new V(),lastRoot=new V(),velocity=new V(),futureRoot=new V()
 const rootQ=new Q(),rootQInv=new Q(),futureQ=new Q(),yawDelta=new Q(),rootInverse=new T.Matrix4(),orientationMatrix=new T.Matrix4()
 const end=new V(),h=new V(),k=new V(),d=new V(),side=new V(),axis=new V(),local=new V(),relative=new T.Matrix4()
 const parentQ=new Q(),targetQ=new Q(),workQ=new Q()
 const states=chains.map(c=>({
  c,anchor:new V(),start:new V(),target:new V(),current:new V(),local:new V(),
  plantQ:new Q(),swingQ:new Q(),currentQ:new Q(),targetQ:new Q(),settleTarget:new V(),soleOffsets:[],
  phaseLast:0,settling:false,settleTime:0,fromPhase:stance,amplitude:1
 }))
 let ready=false,phase=0,legPhase=0,previousYaw=0
 function sampleFloor(x,z){
  const y=height(x,z)
  return Number.isFinite(y)?y:0
 }
 function refreshRoot(){
  dog.updateWorldMatrix(true,true)
  dog.getWorldPosition(root)
  dog.getWorldQuaternion(rootQ)
 }
 function alignToFloor(x,z,baseQ,out){
  const e=.006
  let dx=(sampleFloor(x+e,z)-sampleFloor(x-e,z))/(2*e),dz=(sampleFloor(x,z+e)-sampleFloor(x,z-e))/(2*e)
  const slope=Math.hypot(dx,dz)
  if(slope>.35){const scale=.35/slope;dx*=scale;dz*=scale}
  normal.set(-dx,1,-dz).normalize()
  forward.set(0,0,1).applyQuaternion(baseQ).addScaledVector(normal,-normal.dot(forward)).normalize()
  right.crossVectors(normal,forward).normalize()
  forward.crossVectors(right,normal).normalize()
  orientationMatrix.makeBasis(right,normal,forward)
  out.setFromRotationMatrix(orientationMatrix)
 }
 function soleHeight(s,x,z,orientation){
  const offsets=s.soleOffsets
  if(!offsets.length)return sampleFloor(x,z)+(Number.isFinite(s.c.C.y)?s.c.C.y:soleOffset)
  let floorY=-Infinity
  for(let j=0;j<offsets.length;j++){
   sample.copy(offsets[j]).applyQuaternion(orientation)
   const y=sampleFloor(x+sample.x,z+sample.z)-sample.y
   if(y>floorY)floorY=y
  }
  return floorY
 }
 function collectSoleOffsets(){
  for(let i=0;i<states.length;i++)states[i].soleOffsets.length=0
  for(let i=0;i<positions.count;i++){
   sample.fromBufferAttribute(positions,i)
   if(sample.y>=.088)continue
   for(let j=0;j<states.length;j++){
    const s=states[j],c=s.c
    if(sample.x*c.sign<=.009||((sample.z>.032)!==c.fore))continue
    sample.sub(c.C)
    s.soleOffsets.push(sample.clone())
    break
   }
  }
 }
 function seed(clock,attention,turn){
  asset.animate(phase,0,clock,attention,turn,false)
  refreshRoot()
  asset.bones.update()
  collectSoleOffsets()
  rootInverse.copy(dog.matrixWorld).invert()
  for(let i=0;i<states.length;i++){
   const s=states[i],c=s.c
   s.anchor.copy(c.C).applyMatrix4(dog.matrixWorld)
   alignToFloor(s.anchor.x,s.anchor.z,rootQ,s.plantQ)
   s.anchor.y=soleHeight(s,s.anchor.x,s.anchor.z,s.plantQ)
   s.start.copy(s.anchor);s.target.copy(s.anchor);s.current.copy(s.anchor)
   s.swingQ.copy(s.plantQ);s.currentQ.copy(s.plantQ);s.targetQ.copy(s.plantQ)
   s.phaseLast=(legPhase+c.lead)%1
   s.settling=false;s.settleTime=0
   c.planted=true;c.phase=s.phaseLast;c.contact.copy(c.C)
  }
  for(let i=0;i<states.length;i++){
   const s=states[i]
   solve(s,s.anchor,s.plantQ)
  }
  dog.updateWorldMatrix(true,true);asset.bones.update()
  lastRoot.copy(root);previousYaw=dog.rotation.y
  ready=true
 }
 function setWorldPawOrientation(paw,worldOrientation){
  paw.updateWorldMatrix(true,false)
  parentQ.setFromRotationMatrix(paw.parent.matrixWorld).invert()
  paw.quaternion.copy(parentQ).multiply(worldOrientation)
  paw.updateWorldMatrix(true,true)
 }
 function orientInRoot(bone,target){
  relative.multiplyMatrices(rootInverse,bone.parent.matrixWorld)
  parentQ.setFromRotationMatrix(relative).invert()
  bone.quaternion.copy(parentQ).multiply(target)
  bone.updateWorldMatrix(true,true)
 }
 function solve(s,worldEnd,worldOrientation){
  const c=s.c,upper=c.upper,lower=c.lower,paw=c.paw
  end.copy(worldEnd).applyMatrix4(rootInverse)
  c.contact.copy(end)
  upper.position.copy(upper.userData.bind)
  upper.updateWorldMatrix(true,true)
  relative.multiplyMatrices(rootInverse,upper.matrixWorld)
  h.setFromMatrixPosition(relative)
  d.subVectors(end,h)
  let span=d.length()
  if(span<1e-8){d.set(0,-1,0);span=1e-8}else d.multiplyScalar(1/span)
  const reach=c.len1+c.len2-.0013
  if(span>reach){
   h.addScaledVector(d,span-reach)
   relative.multiplyMatrices(rootInverse,upper.parent.matrixWorld).invert()
   upper.position.copy(local.copy(h).applyMatrix4(relative))
   upper.updateWorldMatrix(true,true)
   span=reach
  }
  const along=(c.len1*c.len1-c.len2*c.len2+span*span)/(2*span)
  side.set(c.sign*.045,0,c.fore?-1:1)
  side.addScaledVector(d,-side.dot(d)).normalize()
  k.copy(h).addScaledVector(d,along).addScaledVector(side,Math.sqrt(Math.max(0,c.len1*c.len1-along*along)))
  orientInRoot(upper,workQ.setFromUnitVectors(c.U,axis.subVectors(k,h).normalize()))
  orientInRoot(lower,workQ.setFromUnitVectors(c.D,axis.subVectors(end,k).normalize()))
  setWorldPawOrientation(paw,worldOrientation)
 }
 function update(dt,clock,attention=0,turn=0){
  dt=Number.isFinite(dt)&&dt>0?dt:0
  clock=Number.isFinite(clock)?clock:0
  attention=Number.isFinite(attention)?attention:0
  turn=Number.isFinite(turn)?turn:0
  refreshRoot()
  if(!ready){seed(clock,attention,turn);return chains}
  const yaw=dog.rotation.y,dyaw=Math.atan2(Math.sin(yaw-previousYaw),Math.cos(yaw-previousYaw))
  const invDt=dt>1e-6?1/dt:0
  velocity.subVectors(root,lastRoot).multiplyScalar(invDt)
  const omega=dyaw*invDt
  let motionSpeed=Math.hypot(velocity.x,velocity.z)
  for(let i=0;i<states.length;i++){
   const c=states[i].c
   const rx=c.C.x*Math.cos(yaw)+c.C.z*Math.sin(yaw)
   const rz=-c.C.x*Math.sin(yaw)+c.C.z*Math.cos(yaw)
   const footSpeed=Math.hypot(velocity.x+omega*rz,velocity.z-omega*rx)
   if(footSpeed>motionSpeed)motionSpeed=footSpeed
  }
  if(motionSpeed<.012)motionSpeed=0
  if(motionSpeed&&dt){phase=(phase+motionSpeed*dt/bodyStride)%1;legPhase=(legPhase+motionSpeed*dt/stepLength)%1}
  const moving=Math.min(1.2,Math.hypot(velocity.x,velocity.z)/.46)
  asset.animate(phase,moving,clock,attention,turn,false)
  refreshRoot()
  rootInverse.copy(dog.matrixWorld).invert()
  rootQInv.copy(rootQ).invert()
  localVelocity.copy(velocity).applyQuaternion(rootQInv)
  for(let i=0;i<states.length;i++){
   const s=states[i],c=s.c
   const stepX=localVelocity.x+omega*c.C.z,stepZ=localVelocity.z-omega*c.C.x,footSpeed=Math.hypot(stepX,stepZ)
   let u=(legPhase+c.lead)%1
   const prev=s.phaseLast
   const landed=prev>stance&&u<=stance
   c.phase=u
   // On restart a paw can be resting part-way through its swing phase.
   // Use the remaining time and measure the arc from the planted paw.
   if(c.planted&&u>stance&&footSpeed>.012&&motionSpeed){
    s.start.copy(s.anchor);s.current.copy(s.anchor);s.swingQ.copy(s.plantQ)
    s.fromPhase=prev>stance?prev:stance
    s.amplitude=(1-s.fromPhase)/(1-stance)
    c.planted=false;s.settling=false
    const swingTime=(1-u)*stepLength/motionSpeed
    yawDelta.setFromAxisAngle(up,omega*swingTime)
    futureQ.copy(yawDelta).multiply(rootQ)
    futureRoot.copy(root).addScaledVector(velocity,swingTime)
    const leadScale=contactLead*s.amplitude/motionSpeed
    s.local.copy(c.C);s.local.x+=stepX*leadScale;s.local.z+=stepZ*leadScale
    s.target.copy(s.local).applyQuaternion(futureQ).add(futureRoot)
    alignToFloor(s.target.x,s.target.z,futureQ,s.targetQ)
    s.target.y=soleHeight(s,s.target.x,s.target.z,s.targetQ)
   }else if(landed&&!c.planted&&!s.settling){
    c.planted=true;s.anchor.copy(s.target);s.plantQ.copy(s.targetQ)
   }
   if(!motionSpeed&&!c.planted&&!s.settling){
    s.settling=true;s.settleTime=0;s.start.copy(s.current)
    s.settleTarget.copy(c.C).applyQuaternion(rootQ).add(root)
    alignToFloor(s.settleTarget.x,s.settleTarget.z,rootQ,s.targetQ)
    s.settleTarget.y=soleHeight(s,s.settleTarget.x,s.settleTarget.z,s.targetQ)
    s.swingQ.copy(s.currentQ)
   }
   if(s.settling){
    s.settleTime=Math.min(.16,s.settleTime+dt)
    const t=s.settleTime/.16,e=t*t*(3-2*t)
    s.current.lerpVectors(s.start,s.settleTarget,e)
    targetQ.slerpQuaternions(s.swingQ,s.targetQ,e)
    s.current.y=soleHeight(s,s.current.x,s.current.z,targetQ)+Math.sin(Math.PI*t)*.012
    if(t>=1){s.anchor.copy(s.settleTarget);s.plantQ.copy(s.targetQ);s.current.copy(s.anchor);s.settling=false;c.planted=true}
    else c.planted=false
    s.currentQ.copy(targetQ)
    solve(s,s.current,targetQ)
   }else if(c.planted){
    solve(s,s.anchor,s.plantQ)
   }else{
    const t=Math.max(0,Math.min(1,(u-s.fromPhase)/(1-s.fromPhase)))
    const e=t-.0125*Math.sin(2*Math.PI*t)
    s.current.lerpVectors(s.start,s.target,e)
    targetQ.slerpQuaternions(s.swingQ,s.targetQ,e)
    s.current.y=soleHeight(s,s.current.x,s.current.z,targetQ)+Math.sin(Math.PI*t)*.022*s.amplitude
    s.currentQ.copy(targetQ)
    solve(s,s.current,targetQ)
   }
   s.phaseLast=u
  }
  dog.updateWorldMatrix(true,true)
  asset.bones.update()
  lastRoot.copy(root);previousYaw=yaw
  return chains
 }
 update.phase=()=>phase
 return update
}

// One translucent mesh for ground contact on devices without a shadow map.
// The outer falloff approximates the body shadow. Each pad softens as it rises.
function corgiContact(T,asset){
 const sectors=16,layers=4,n=sectors*layers,vertices=5*n
 const pos=new T.BufferAttribute(new Float32Array(vertices*3),3).setUsage(T.DynamicDrawUsage)
 const tint=new T.BufferAttribute(new Float32Array(vertices*4),4).setUsage(T.DynamicDrawUsage)
 const triangles=[],geo=new T.BufferGeometry()
 for(let base=0;base<vertices;base+=n){
  for(let ring=0;ring<layers-1;ring++)for(let j=0;j<sectors;j++){
   const a=base+ring*sectors+j,b=base+ring*sectors+(j+1)%sectors
   triangles.push(a,b,a+sectors,b,b+sectors,a+sectors)
  }
 }
 geo.setIndex(triangles);geo.setAttribute('position',pos);geo.setAttribute('color',tint)
 const mat=new T.MeshBasicMaterial({vertexColors:true,transparent:true,depthWrite:false,polygonOffset:true,polygonOffsetFactor:-1,polygonOffsetUnits:-1})
 const shadow=new T.Mesh(geo,mat);shadow.name='Pad contact';shadow.frustumCulled=false
 asset.dog.add(shadow)
 const X=[],Z=[],A=[]
 for(let k=0;k<n;k++){
  const theta=k*2*Math.PI/sectors,r=[0,.33,.64,1][Math.floor(k/sectors)]
  X.push(Math.cos(theta)*r);Z.push(Math.sin(theta)*r)
  A.push([1,.76,.30,0][Math.floor(k/sectors)])
 }
 function oval(slot,x,z,rx,rz,alpha,level=0){
  const start=slot*n
  for(let k=0;k<n;k++){
   pos.setXYZ(start+k,x+X[k]*rx,.0017+level,z+Z[k]*rz)
   tint.setXYZW(start+k,.013,.007,.004,A[k]*alpha)
  }
 }
 oval(0,0,.027,.223,.435,.255)
 return {
  update(floor){
   const dog=asset.dog,p=dog.position,s=Math.sin(dog.rotation.y),r=Math.cos(dog.rotation.y)
   for(let i=0;i<4;i++){
    const c=asset.animate.chains[i],a=c.contact,z=a.z+(c.fore?.019:.049)
    const level=floor?floor(p.x+r*a.x+s*z,p.z+r*z-s*a.x)-p.y:0
    const h=T.MathUtils.clamp((a.y-c.C.y-level)*24,0,1)
    oval(1+i,a.x,z,.070+h*.019,.094+h*.018,.6-.48*h,level)
   }
   pos.needsUpdate=tint.needsUpdate=true
  },
  dispose(){shadow.removeFromParent();mat.dispose();geo.dispose()}
 }
}
// Only the two irises and four lids move. The rig still uses four material batches.
// Intermediate targets follow the curved surface during a blink.
function pembrokeEyes(dog,buffer,base,tracks){
 const parts=tracks.map(([group,name,first,count,offsets])=>{
  const {position:p,normal:n}=dog.getObjectByName(group).geometry.attributes
  const start=3*first,size=count*3,end=start+size
  if(end>p.array.length)throw Error('Invalid eye data')
  const rest=p.array.slice(start,end),normal=n.array.slice(start,end)
  const keys=offsets.map(offset=>({
   delta:new Int16Array(buffer,base+offset,size),
   normal:new Int8Array(buffer,base+offset+2*size,size)
  }))
  return {iris:name.startsWith('Iris.'),keys,rest,normal,p,n,start,size}
 })
 const state={blink:-1,gaze:-2,set}
 function set(blink,gaze=0){
  blink=Math.max(0,Math.min(1,blink));gaze=Math.max(-1,Math.min(1,gaze))
  if(blink===state.blink&&gaze===state.gaze)return
  for(const part of parts){
   const {iris,keys,rest,normal,p,n,start,size}=part
   if(iris?state.gaze===gaze:state.blink===blink)continue
   const q=blink*4,k=Math.min(3,Math.floor(q))
   const a=iris?null:keys[k-1],b=iris?keys[gaze<0?0:1]:keys[k]
   const t=iris?Math.abs(gaze):q-k,u=1-t,na=a?a.normal:normal
   for(let i=0;i<size;i++){
    p.array[start+i]=rest[i]+1e-6*(u*(a?a.delta[i]:0)+t*b.delta[i])
    n.array[start+i]=Math.round(u*na[i]+t*b.normal[i])
   }
   // Keep pending ranges bounded while the preview is hidden.
   if(p.addUpdateRange&&p.updateRanges.length<4){
    p.addUpdateRange(start,size);n.addUpdateRange(start,size)
   }else if(p.clearUpdateRanges){
    p.clearUpdateRanges();n.clearUpdateRanges()
    p.addUpdateRange(0,p.array.length);n.addUpdateRange(0,n.array.length)
   }
   p.needsUpdate=n.needsUpdate=true
  }
  state.blink=blink;state.gaze=gaze
 }
 return state
}
function blinkAmount(t){
 const q=Math.min(1,Math.max(0,Math.min(t/.063,(.214-t)/.105)))
 return q*q*(3-2*q)
}

// Apply draft colours once before seeding the hairs. Keep the pale blaze,
// undercoat, eye rims and pupils. No changes to the original pet or save.
function pembrokeDyes(T,dog,tracks,palette){
 const decode=hex=>/^#[a-f0-9]{6}$/i.test(hex)?new T.Color(hex):null
 const dye=decode(palette.base)
 if(dye){
  const c=dog.getObjectByName('Coat').geometry.attributes.color.array
  const neutral=new T.Color('#c87943')
  for(let i=0;i<c.length;i+=3){
   const r=c[i],g=c[i+1],b=c[i+2]
   const a=Math.min(1,Math.max(0,(r-b*1.52)*4))*Math.min(1,g*20)
   const value=Math.min(1.45,r/neutral.r)
   c[i]+=a*(dye.r*value-r);c[i+1]+=a*(dye.g*value-g);c[i+2]+=a*(dye.b*value-b)
  }
 }
 for(const [group,name,start,count] of tracks){
  if(!name.startsWith('Iris.'))continue
  const iris=decode(name.endsWith('.R')&&palette.right?palette.right:palette.iris)
  if(!iris)continue
  const c=dog.getObjectByName(group).geometry.attributes.color.array
  for(let i=start*3;i<(start+count)*3;i+=3){
   const strength=Math.max(0,Math.min(1,(c[i]-.017)*42))
   const value=Math.min(1,c[i]*8)
   c[i]+=strength*(iris.r*value-c[i]);c[i+1]+=strength*(iris.g*value-c[i+1]);c[i+2]+=strength*(iris.b*value-c[i+2])
  }
 }
}

// Short undercoat seen between the longer guard hairs. Sample the rest mesh
// so the direction of the hair follows the skin during a turn or stride.
function pembrokeUndercoat(T,material){
 const n=256,field=new Uint8Array(n*n)
 let seed=70319
 function sample(){seed=(Math.imul(seed,1664525)+1013904223)>>>0;return seed/4294967296}
 function comb(size){
  const rows=n/size,knots=new Float32Array(rows*n)
  for(let i=0;i<knots.length;i++)knots[i]=sample()-.5
  return (x,y)=>{
   const j=Math.floor(y/size),f=y/size-j,t=f*f*(3-2*f)
   return knots[x+(j%rows)*n]*(1-t)+knots[x+((j+1)%rows)*n]*t
  }
 }
 const short=comb(8),long=comb(32)
 for(let y=0;y<n;y++)for(let x=0;x<n;x++){
  const k=(x+1)%n
  field[x+y*n]=Math.round(128+102*short(x,y)+81*long(x,y)+44*long(k,y)+18*(sample()-.5))
 }
 const map=new T.DataTexture(field,n,n,T.RedFormat)
 map.wrapS=map.wrapT=T.RepeatWrapping
 map.magFilter=T.LinearFilter;map.minFilter=T.LinearMipmapLinearFilter
 map.generateMipmaps=true;map.needsUpdate=true
 material.customProgramCacheKey=()=> 'pembroke-coat-v1'
 material.onBeforeCompile=shader=>{
  shader.uniforms.coatFibre={value:map}
  const decl='varying vec3 underPosition,underNormal;\n'
  shader.vertexShader=decl+shader.vertexShader.replace('#include <begin_vertex>',
   '#include <begin_vertex>\n underPosition=position;underNormal=normal;')
  shader.fragmentShader=decl+'uniform sampler2D coatFibre;\n'+shader.fragmentShader.replace('#include <color_fragment>',`
   #include <color_fragment>
   vec3 p=underPosition;
   vec3 weights=underNormal*underNormal;
   weights*=weights;weights/=max(.0001,dot(weights,vec3(1.)));
   float neck=smoothstep(.10,.26,p.z);
   float jaw=smoothstep(.337,.39,p.y);
   float ripple=.0021*sin(76.*p.z+23.*p.x+39.*p.y)+.0016*sin(93.*p.y-13.*p.z);
   vec2 side=vec2(p.y+(.19-.65*neck)*p.z+ripple,p.z);
   vec2 back=vec2(p.x*(1.+.19*neck)+ripple,p.z);
   vec2 face=vec2(p.x*(1.04-.35*jaw)+ripple,p.y);
   vec3 grain=vec3(texture2D(coatFibre,side*7.).r,texture2D(coatFibre,back*7.).r,texture2D(coatFibre,face*7.).r);
   diffuseColor.rgb*=1.+.74*(dot(grain,weights)-.502);
  `)
 }
 return map
}

// Directional, short guard coat for the Blender study model.
function groomStudy(T, model, count = 36000) {
  const MAX_TRIANGLES = 36000;
  const FAR_TRIANGLES = 12000;
  let body = null;
  const hasCoatMaterial = material => {
    const list = Array.isArray(material) ? material : [material];
    return list.some(item => item && typeof item.name === 'string' && item.name.startsWith('Coat'));
  };
  model.traverse(object => {
    if (!body && object.isMesh && object.geometry?.attributes?.color && hasCoatMaterial(object.material)) body = object;
  });
  if (!body) return null;

  const requested = Number.isFinite(Number(count)) ? Math.floor(Number(count)) : MAX_TRIANGLES;
  const limit = Math.max(0, Math.min(MAX_TRIANGLES, requested));
  if (!limit) return null;

  const skin = body.geometry;
  if (!skin.attributes.normal) skin.computeVertexNormals();
  const position = skin.attributes.position;
  const normal = skin.attributes.normal;
  const color = skin.attributes.color;
  const skinIndex = skin.attributes.skinIndex;
  const skinWeight = skin.attributes.skinWeight;
  const canSkin = !!(body.isSkinnedMesh && body.skeleton && skinIndex && skinWeight &&
    skinIndex.itemSize >= 4 && skinWeight.itemSize >= 4);
  const index = skin.index;
  const triangleCount = Math.floor((index ? index.count : position.count) / 3);
  if (!triangleCount) return null;

  const v0 = new T.Vector3();
  const v1 = new T.Vector3();
  const v2 = new T.Vector3();
  const point = new T.Vector3();
  const centroid = new T.Vector3();
  const surfaceNormal = new T.Vector3();
  const comb = new T.Vector3();
  const side = new T.Vector3();
  const fallback = new T.Vector3();
  const chestDirection = new T.Vector3(0, -0.89, -0.46);
  const ruffDirection = new T.Vector3();
  const legDirection = new T.Vector3();
  const cheekDirection = new T.Vector3();
  const earDirection = new T.Vector3();
  const root = new T.Vector3();
  const base = new T.Vector3();
  const left = new T.Vector3();
  const right = new T.Vector3();
  const tip = new T.Vector3();
  const c0 = new T.Vector3();
  const c1 = new T.Vector3();
  const areaCdf = new Float64Array(triangleCount);
  let totalWeight = 0;

  const vertexAt = i => index ? index.getX(i) : i;
  const clamp01 = value => Math.max(0, Math.min(1, value));
  const smooth = (a, b, value) => {
    const t = clamp01((value - a) / (b - a));
    return t * t * (3 - 2 * t);
  };
  for (let triangle = 0; triangle < triangleCount; triangle++) {
    const offset = triangle * 3;
    const ia = vertexAt(offset);
    const ib = vertexAt(offset + 1);
    const ic = vertexAt(offset + 2);
    v0.fromBufferAttribute(position, ia);
    v1.fromBufferAttribute(position, ib);
    v2.fromBufferAttribute(position, ic);
    const area2 = v1.sub(v0).cross(v2.sub(v0)).length();
    if (area2 > 1e-12) {
      centroid.set(
        (position.getX(ia) + position.getX(ib) + position.getX(ic)) / 3,
        (position.getY(ia) + position.getY(ib) + position.getY(ic)) / 3,
        (position.getZ(ia) + position.getZ(ib) + position.getZ(ic)) / 3
      );
      const absX = Math.abs(centroid.x);
      const ruff = smooth(0.17, 0.24, centroid.z) * (1 - smooth(0.31, 0.37, centroid.z)) *
        smooth(0.19, 0.25, centroid.y) * (1 - smooth(0.35, 0.40, centroid.y));
      const cheek = smooth(0.042, 0.065, absX) * smooth(0.295, 0.33, centroid.y) *
        (1 - smooth(0.37, 0.39, centroid.y)) * smooth(0.225, 0.27, centroid.z) *
        (1 - smooth(0.35, 0.38, centroid.z));
      const ear = smooth(0.405, 0.428, centroid.y) * smooth(0.18, 0.22, centroid.z) *
        (1 - smooth(0.335, 0.37, centroid.z)) * (1 - smooth(0.52, 0.55, centroid.y));
      totalWeight += area2 * (1 + 0.9 * ruff + 0.45 * cheek + 4 * ear);
    }
    areaCdf[triangle] = totalWeight;
  }
  if (!(totalWeight > 0)) return null;

  const positions = new Float32Array(limit * 9);
  const normals = new Float32Array(limit * 9);
  const colors = new Float32Array(limit * 9);
  const outSkinIndex = canSkin ? new Uint16Array(limit * 12) : null;
  const outSkinWeight = canSkin ? new Float32Array(limit * 12) : null;

  let seed = 42009;
  const random = () => {
    seed = (Math.imul(1664525, seed) + 1013904223) >>> 0;
    return seed / 4294967296;
  };
  const pickTriangle = value => {
    let low = 0;
    let high = triangleCount - 1;
    while (low < high) {
      const middle = (low + high) >>> 1;
      if (value <= areaCdf[middle]) high = middle;
      else low = middle + 1;
    }
    return low;
  };
  const interpolate = (out, attribute, ia, ib, ic, a, b, c) => {
    out.fromBufferAttribute(attribute, ia).multiplyScalar(a)
      .addScaledVector(v1.fromBufferAttribute(attribute, ib), b)
      .addScaledVector(v2.fromBufferAttribute(attribute, ic), c);
    return out;
  };
  const component = (attribute, vertex, slot) => {
    if (slot === 0) return attribute.getX(vertex);
    if (slot === 1) return attribute.getY(vertex);
    if (slot === 2) return attribute.getZ(vertex);
    return attribute.getW(vertex);
  };
  const mergedBones = new Uint16Array(12);
  const mergedWeights = new Float64Array(12);
  const packedBones = new Uint16Array(4);
  const packedWeights = new Float32Array(4);
  let mergedCount = 0;
  const mergeVertex = (vertex, factor) => {
    for (let slot = 0; slot < 4; slot++) {
      const bone = component(skinIndex, vertex, slot);
      const weight = component(skinWeight, vertex, slot) * factor;
      let found = -1;
      for (let i = 0; i < mergedCount; i++) {
        if (mergedBones[i] === bone) {
          found = i;
          break;
        }
      }
      if (found < 0) {
        found = mergedCount++;
        mergedBones[found] = bone;
        mergedWeights[found] = 0;
      }
      mergedWeights[found] += weight;
    }
  };
  const prepareSkin = (ia, ib, ic, a, b, c) => {
    if (!canSkin) return;
    mergedCount = 0;
    mergeVertex(ia, a);
    mergeVertex(ib, b);
    mergeVertex(ic, c);
    for (let i = 1; i < mergedCount; i++) {
      const bone = mergedBones[i];
      const weight = mergedWeights[i];
      let j = i - 1;
      while (j >= 0 && mergedWeights[j] < weight) {
        mergedBones[j + 1] = mergedBones[j];
        mergedWeights[j + 1] = mergedWeights[j];
        j--;
      }
      mergedBones[j + 1] = bone;
      mergedWeights[j + 1] = weight;
    }
    let sum = 0;
    const kept = Math.min(4, mergedCount);
    for (let slot = 0; slot < kept; slot++) sum += mergedWeights[slot];
    sum = sum || 1;
    for (let slot = 0; slot < 4; slot++) {
      packedBones[slot] = slot < kept ? Math.min(65535, mergedBones[slot]) : 0;
      packedWeights[slot] = slot < kept ? mergedWeights[slot] / sum : 0;
    }
  };
  const writeSkin = firstVertex => {
    if (!canSkin) return;
    for (let vertex = 0; vertex < 3; vertex++) {
      const offset = (firstVertex + vertex) * 4;
      outSkinIndex.set(packedBones, offset);
      outSkinWeight.set(packedWeights, offset);
    }
  };

  let actualTriangles = 0;
  let attempts = 0;
  const maxAttempts = limit * 4 + 64;
  while (actualTriangles < limit && attempts++ < maxAttempts) {
    const chosen = pickTriangle(random() * totalWeight);
    const triangleOffset = chosen * 3;
    const ia = vertexAt(triangleOffset);
    const ib = vertexAt(triangleOffset + 1);
    const ic = vertexAt(triangleOffset + 2);
    const rootU = Math.sqrt(random());
    const a = 1 - rootU;
    const b = rootU * random();
    const c = rootU - b;
    interpolate(point, position, ia, ib, ic, a, b, c);
    interpolate(surfaceNormal, normal, ia, ib, ic, a, b, c).normalize();
    if (surfaceNormal.lengthSq() < 0.5) continue;

    const x = point.x;
    const y = point.y;
    const z = point.z;
    // Leave only the downward-facing sole surfaces bare. Fur still reaches
    // the sides and tops of the short paws.
    if (y < 0.035 && surfaceNormal.y < -0.78) continue;

    const absX = Math.abs(x);
    const eyeDistance = Math.hypot((absX - 0.048) / 0.027, (y - 0.386) / 0.024, (z - 0.376) / 0.045);
    // Leave room for the small offsets that spread nearby hairs away from their roots.
    const onEye = eyeDistance < 1.16;
    const onMuzzle = absX < 0.040 && y > 0.307 && y < 0.371 && z > 0.395;
    if (onEye || onMuzzle) continue;

    const frontLegDistance = Math.hypot(absX - 0.069, z - 0.231);
    const rearLegDistance = Math.hypot(absX - 0.072, z + 0.258);
    const legWeight = (1 - smooth(0.052, 0.102, Math.min(frontLegDistance, rearLegDistance))) *
      (1 - smooth(0.215, 0.285, y));
    const chestWeight = smooth(0.08, 0.25, z) * (1 - smooth(0.23, 0.32, y));
    const ruffWeight = smooth(0.17, 0.24, z) * (1 - smooth(0.31, 0.37, z)) *
      smooth(0.19, 0.25, y) * (1 - smooth(0.35, 0.40, y));
    const cheekWeight = smooth(0.042, 0.065, absX) * smooth(0.295, 0.33, y) *
      (1 - smooth(0.37, 0.39, y)) * smooth(0.225, 0.27, z) * (1 - smooth(0.35, 0.38, z));
    const earWeight = smooth(0.405, 0.428, y) * smooth(0.18, 0.22, z) *
      (1 - smooth(0.335, 0.37, z)) * (1 - smooth(0.52, 0.55, y));
    const earProgress = smooth(0.41, 0.51, y);

    comb.set(0, -0.16, -1);
    if (chestWeight > 0.1) comb.lerp(chestDirection, chestWeight * 0.86);
    if (ruffWeight > 0.04) {
      ruffDirection.set(x < 0 ? -0.28 : 0.28, -0.78, -0.57);
      comb.lerp(ruffDirection, ruffWeight * 0.92);
    }
    if (legWeight > 0.1) {
      const frontLeg = frontLegDistance < rearLegDistance;
      legDirection.set(x < 0 ? -0.08 : 0.08, -0.98, frontLeg ? 0.13 : -0.10);
      comb.lerp(legDirection, legWeight * 0.94);
    }
    if (cheekWeight > 0.05) {
      cheekDirection.set(x < 0 ? -0.60 : 0.60, -0.24, -0.76);
      comb.lerp(cheekDirection, cheekWeight * 0.9);
    }
    if (earWeight > 0.05) {
      earDirection.set(x < 0 ? -0.24 : 0.24, 0.96, -0.08 - 0.12 * earProgress);
      comb.lerp(earDirection, earWeight * 0.92);
    }
    comb.addScaledVector(surfaceNormal, -comb.dot(surfaceNormal));
    if (comb.lengthSq() < 1e-5) {
      fallback.set(0, 0, -1).addScaledVector(surfaceNormal, surfaceNormal.z);
      if (fallback.lengthSq() < 1e-5) fallback.set(1, 0, 0).addScaledVector(surfaceNormal, -surfaceNormal.x);
      comb.copy(fallback);
    }
    comb.normalize();
    side.crossVectors(comb, surfaceNormal).normalize();
    if (side.lengthSq() < 0.5) continue;
    comb.addScaledVector(side, (random() - 0.5) * 0.12).normalize();
    side.crossVectors(comb, surfaceNormal).normalize();

    interpolate(c0, color, ia, ib, ic, a, b, c);
    const legScale = 1 - 0.28 * legWeight;
    const faceScale = 1 - 0.38 * cheekWeight;
    let baseLength = 0.0065 + random() * 0.0040;
    baseLength += 0.0030 * chestWeight + 0.0025 * ruffWeight;
    baseLength -= 0.0024 * cheekWeight;
    baseLength -= 0.0018 * earWeight;
    const strandLength = Math.max(0.0034, Math.min(0.0145, baseLength * legScale * faceScale));
    const clumpSize = Math.min(3, limit - actualTriangles);
    const rootLift = 0.00010;
    root.copy(point).addScaledVector(surfaceNormal, rootLift);
    const clumpTone = 0.985 + random() * 0.03;
    const commonSplay = (random() - 0.5) * 0.10;
    prepareSkin(ia, ib, ic, a, b, c);

    for (let blade = 0; blade < clumpSize; blade++) {
      const bladeIndex = actualTriangles;
      const bladeOffset = clumpSize === 1 ? 0 : (blade - (clumpSize - 1) / 2) * 0.00030;
      const width = (0.00034 + random() * 0.00016) * (1 - 0.22 * cheekWeight - 0.10 * earWeight);
      base.copy(root).addScaledVector(side, bladeOffset);
      left.copy(base).addScaledVector(side, -width);
      right.copy(base).addScaledVector(side, width);
      const fan = commonSplay + (blade - (clumpSize - 1) / 2) * 0.045 + (random() - 0.5) * 0.045;
      tip.copy(base)
        .addScaledVector(comb, strandLength)
        .addScaledVector(side, strandLength * fan)
        .addScaledVector(surfaceNormal, strandLength * (0.10 + random() * 0.11));
      const start = bladeIndex * 9;
      left.toArray(positions, start);
      right.toArray(positions, start + 3);
      tip.toArray(positions, start + 6);
      for (let vertex = 0; vertex < 3; vertex++) surfaceNormal.toArray(normals, start + vertex * 3);
      const variation = clumpTone * (0.99 + (random() - 0.5) * 0.018);
      c1.copy(c0).multiplyScalar(variation * 0.96).toArray(colors, start);
      c1.copy(c0).multiplyScalar(variation * 0.98).toArray(colors, start + 3);
      c1.copy(c0).multiplyScalar(variation * 1.035).toArray(colors, start + 6);
      writeSkin(bladeIndex * 3);
      actualTriangles++;
    }
  }

  if (!actualTriangles) return null;
  const vertexTotal = actualTriangles * 3;
  const geometry = new T.BufferGeometry();
  geometry.setAttribute('position', new T.BufferAttribute(positions.subarray(0, vertexTotal * 3), 3));
  geometry.setAttribute('normal', new T.BufferAttribute(normals.subarray(0, vertexTotal * 3), 3));
  geometry.setAttribute('color', new T.BufferAttribute(colors.subarray(0, vertexTotal * 3), 3));
  if (canSkin) {
    geometry.setAttribute('skinIndex', new T.BufferAttribute(outSkinIndex.subarray(0, vertexTotal * 4), 4));
    geometry.setAttribute('skinWeight', new T.BufferAttribute(outSkinWeight.subarray(0, vertexTotal * 4), 4));
  }

  const material = new T.MeshStandardMaterial({
    name: 'Coat fibres', vertexColors: true, roughness: 0.96, metalness: 0
  });
  const fibre = canSkin ? new T.SkinnedMesh(geometry, material) : new T.Mesh(geometry, material);
  fibre.name = 'Guard hairs';
  // Keep individual blades out of the cabin depth buffer. Screen-space
  // contact shadows must follow the continuous body underneath the coat.
  // Draw after opaque surfaces and keep the normal depth test for occlusion.
  fibre.renderOrder = 2;
  fibre.material.depthWrite = false;
  fibre.castShadow = false;
  fibre.receiveShadow = true;
  if (canSkin) fibre.bind(body.skeleton, body.bindMatrix);
  body.add(fibre);

  const nearTriangles = actualTriangles;
  const farTriangles = Math.min(nearTriangles, FAR_TRIANGLES);
  const setDetail = level => {
    const selected = level === 'far' ? farTriangles : nearTriangles;
    geometry.setDrawRange(0, selected * 3);
    fibre.userData.activeDetail = level === 'far' ? 'far' : 'near';
    return fibre;
  };
  fibre.userData.setDetail = setDetail;
  fibre.userData.detail = { farTriangles, nearTriangles, maxTriangles: MAX_TRIANGLES };
  setDetail('near');
  model.userData.stats = model.userData.stats || {};
  model.userData.stats.hairs = actualTriangles;
  model.userData.stats.hairTriangles = actualTriangles;
  model.userData.stats.hairDetail = fibre.userData.detail;
  model.userData.stats.hairSkinned = canSkin;
  return fibre;
}

// Small ground-navigation controller for the corgi companion.
// Coordinates are cabin x/z metres. The dog faces +Z at angle zero.
function makeCorgiWalk(start, walkable, clearPetLine, floorPathFn) {
  const GRID_MAX = 96;
  const GRID_CAP = GRID_MAX * GRID_MAX;
  const GRID_BASE = 0.20;
  let gridG = null, gridParent = null, gridClosed = null;
  let heapNode = null, heapScore = null, reversePath = null;
  let routeX = new Float32Array(16);
  let routeZ = new Float32Array(16);
  const candX = new Float32Array(12);
  const candZ = new Float32Array(12);
  const candScore = new Float32Array(12);
  const lineStart = { x: 0, z: 0 };

  const w = {
    x: start.x,
    z: start.z,
    angle: start.angle || 0,
    speed: 0,
    following: true,
    step
  };
  let routeCount = 0;
  let routeAt = 0;
  let callPending = false;
  let lastCall = false;
  let planClock = 1;
  let plannedX = start.x;
  let plannedZ = start.z;
  let plannedPX = NaN;
  let plannedPZ = NaN;
  let plannedPA = NaN;
  let mode = 0; // 0 follow, 1 explicit call
  const playerGap2 = 0.70 * 0.70;

  function ensureRouteCapacity(needed) {
    if (needed <= routeX.length) return;
    let capacity = routeX.length;
    while (capacity < needed && capacity < GRID_CAP) capacity = Math.min(GRID_CAP, capacity * 2);
    routeX = new Float32Array(capacity);
    routeZ = new Float32Array(capacity);
  }

  function ensureGridWorkspace() {
    if (gridG) return;
    gridG = new Float32Array(GRID_CAP);
    gridParent = new Int32Array(GRID_CAP);
    gridClosed = new Uint8Array(GRID_CAP);
    heapNode = new Int32Array(GRID_CAP * 10);
    heapScore = new Float32Array(GRID_CAP * 10);
    reversePath = new Int32Array(GRID_CAP);
  }

  function wrapAngle(a) {
    while (a > Math.PI) a -= Math.PI * 2;
    while (a < -Math.PI) a += Math.PI * 2;
    return a;
  }

  function lineOK(x, z, p, checkPlayer) {
    if (!clearPetLine(w, x, z)) return false;
    if (!checkPlayer) return true;
    const dx = x - w.x, dz = z - w.z;
    const n = Math.max(1, Math.ceil(Math.hypot(dx, dz) / 0.10));
    const minSep2 = playerGap2;
    for (let i = 1; i <= n; i++) {
      const q = i / n;
      const sx = w.x + dx * q - p.x;
      const sz = w.z + dz * q - p.z;
      if (sx * sx + sz * sz < minSep2) return false;
    }
    return true;
  }

  function playerSegmentSafe(ax, az, bx, bz, p) {
    const dx = bx - ax, dz = bz - az;
    const n = Math.max(1, Math.ceil(Math.hypot(dx, dz) / 0.10));
    const startDX = ax - p.x, startDZ = az - p.z;
    const startD2 = startDX * startDX + startDZ * startDZ;
    let priorD2 = startD2;
    for (let i = 1; i <= n; i++) {
      const q = i / n;
      const px = ax + dx * q - p.x, pz = az + dz * q - p.z;
      const d2 = px * px + pz * pz;
      if (startD2 >= playerGap2 ? d2 < playerGap2 : (d2 < playerGap2 && d2 + 1e-5 < priorD2)) return false;
      priorD2 = d2;
    }
    return true;
  }

  function planFloorRoute(gx, gz, p) {
    if (typeof floorPathFn !== 'function') return false;
    let points;
    try { points = floorPathFn({ x: w.x, z: w.z }, { x: gx, z: gz }); }
    catch (_) { return false; }
    if (!points || points.length > GRID_CAP - 1) return false;
    ensureRouteCapacity(points.length + 1);
    routeCount = 0; routeAt = 0;
    let ax = w.x, az = w.z;
    lineStart.x = ax; lineStart.z = az;
    for (let i = 0; i <= points.length; i++) {
      const point = i < points.length ? points[i] : null;
      const x = point ? point.x : gx;
      const z = point ? point.z : gz;
      if (!Number.isFinite(x) || !Number.isFinite(z) || !walkable(x, z) ||
          !clearPetLine(lineStart, x, z) || !playerSegmentSafe(ax, az, x, z, p)) {
        routeCount = 0; routeAt = 0; return false;
      }
      if (Math.hypot(x - ax, z - az) > 0.04) {
        routeX[routeCount] = x; routeZ[routeCount] = z; routeCount++;
      }
      ax = x; az = z; lineStart.x = ax; lineStart.z = az;
    }
    return routeCount > 0;
  }

  function heapPush(node, score, size) {
    let i = size;
    while (i > 0) {
      const parent = (i - 1) >> 1;
      if (heapScore[parent] <= score) break;
      heapNode[i] = heapNode[parent];
      heapScore[i] = heapScore[parent];
      i = parent;
    }
    heapNode[i] = node;
    heapScore[i] = score;
    return size + 1;
  }

  function heapPop(size) {
    const node = heapNode[0], score = heapScore[0];
    const lastNode = heapNode[size - 1], lastScore = heapScore[size - 1];
    let i = 0;
    const end = size - 1;
    while (true) {
      let child = i * 2 + 1;
      if (child >= end) break;
      if (child + 1 < end && heapScore[child + 1] < heapScore[child]) child++;
      if (heapScore[child] >= lastScore) break;
      heapNode[i] = heapNode[child];
      heapScore[i] = heapScore[child];
      i = child;
    }
    if (end > 0) {
      heapNode[i] = lastNode;
      heapScore[i] = lastScore;
    }
    return [node, score, end];
  }

  // Build a bounded eight-way A* route. This runs only when a goal changes,
  // never once per rendered frame. The grid also keeps the dog's body clear
  // of the moving player while it searches.
  function buildGridRoute(gx, gz, p) {
    const span = Math.max(Math.abs(gx - w.x), Math.abs(gz - w.z));
    const margin = 1.5;
    const cell = Math.max(GRID_BASE, (span + margin * 2) / (GRID_MAX - 4));
    const ox = Math.floor((Math.min(w.x, gx) - margin) / cell) * cell;
    const oz = Math.floor((Math.min(w.z, gz) - margin) / cell) * cell;
    const cols = Math.min(GRID_MAX, Math.ceil((Math.max(w.x, gx) + margin - ox) / cell) + 1);
    const rows = Math.min(GRID_MAX, Math.ceil((Math.max(w.z, gz) + margin - oz) / cell) + 1);
    const count = cols * rows;
    if (count <= 0 || count > GRID_CAP) return false;
    ensureGridWorkspace();

    const sx = Math.max(0, Math.min(cols - 1, Math.round((w.x - ox) / cell)));
    const sz = Math.max(0, Math.min(rows - 1, Math.round((w.z - oz) / cell)));
    const tx = Math.max(0, Math.min(cols - 1, Math.round((gx - ox) / cell)));
    const tz = Math.max(0, Math.min(rows - 1, Math.round((gz - oz) / cell)));
    const startId = sz * cols + sx;

    function openCell(cx, cz, id) {
      const x = ox + cx * cell, z = oz + cz * cell;
      if (!walkable(x, z)) return false;
      return true;
    }

    let actualStart = startId;
    if (!openCell(sx, sz, startId)) return false;
    let goalId = -1, goalD2 = Infinity;
    for (let r = 0; r <= 3; r++) {
      for (let dz = -r; dz <= r; dz++) for (let dx = -r; dx <= r; dx++) {
        if (r && Math.max(Math.abs(dx), Math.abs(dz)) !== r) continue;
        const cx = tx + dx, cz = tz + dz;
        if (cx < 0 || cz < 0 || cx >= cols || cz >= rows) continue;
        const id = cz * cols + cx;
        if (!openCell(cx, cz, id)) continue;
        const ex = ox + cx * cell - gx, ez = oz + cz * cell - gz;
        const px = ox + cx * cell - p.x, pz = oz + cz * cell - p.z;
        if (px * px + pz * pz < playerGap2) continue;
        const d2 = ex * ex + ez * ez;
        if (d2 < goalD2) { goalD2 = d2; goalId = id; }
      }
      if (goalId >= 0) break;
    }
    if (goalId < 0) return false;
    if (goalId === actualStart) {
      routeCount = 1; routeAt = 0; routeX[0] = gx; routeZ[0] = gz;
      return true;
    }

    gridG.fill(Infinity, 0, count);
    gridParent.fill(-1, 0, count);
    gridClosed.fill(0, 0, count);
    const goalCx = goalId % cols, goalCz = (goalId / cols) | 0;
    const startX = ox + sx * cell, startZ = oz + sz * cell;
    gridG[actualStart] = 0;
    let heapSize = 0;
    const h0 = Math.hypot(goalCx - sx, goalCz - sz) * cell;
    heapSize = heapPush(actualStart, h0, heapSize);
    const dirsX = [-1, 0, 1, -1, 1, -1, 0, 1];
    const dirsZ = [-1, -1, -1, 0, 0, 1, 1, 1];
    const startPDX = startX - p.x, startPDZ = startZ - p.z;
    const startSep2 = startPDX * startPDX + startPDZ * startPDZ;
    let found = false;
    while (heapSize > 0) {
      const popped = heapPop(heapSize);
      const id = popped[0]; heapSize = popped[2];
      if (gridClosed[id]) continue;
      const cx = id % cols, cz = (id / cols) | 0;
      const hx = Math.hypot(goalCx - cx, goalCz - cz) * cell;
      if (popped[1] > gridG[id] + hx + 1e-4) continue;
      if (id === goalId) { found = true; break; }
      gridClosed[id] = 1;
      for (let k = 0; k < 8; k++) {
        const nx = cx + dirsX[k], nz = cz + dirsZ[k];
        if (nx < 0 || nz < 0 || nx >= cols || nz >= rows) continue;
        const nid = nz * cols + nx;
        if (gridClosed[nid] || !openCell(nx, nz, nid)) continue;
        const npx = ox + nx * cell - p.x, npz = oz + nz * cell - p.z;
        const nextSep2 = npx * npx + npz * npz;
        if (nextSep2 < playerGap2) {
          const cpx = ox + cx * cell - p.x, cpz = oz + cz * cell - p.z;
          const curSep2 = cpx * cpx + cpz * cpz;
          if (startSep2 >= playerGap2 || nextSep2 <= curSep2 + 1e-5) continue;
        }
        if (dirsX[k] && dirsZ[k]) {
          const ax = cx + dirsX[k], az = cz;
          const bx = cx, bz = cz + dirsZ[k];
          if (!openCell(ax, az, az * cols + ax) || !openCell(bx, bz, bz * cols + bx)) continue;
        }
        // Validate each longitudinal grid edge with the same door-sill and
        // body-width rules as live movement. This keeps the route inside a
        // hatch when a grid corner sits close to its 44 mm margin.
        if (dirsZ[k]) {
          lineStart.x = ox + cx * cell; lineStart.z = oz + cz * cell;
          if (!clearPetLine(lineStart, ox + nx * cell, oz + nz * cell)) continue;
        } else {
          const mx = ox + (cx + nx) * 0.5 * cell;
          const mz = oz + cz * cell;
          if (!walkable(mx, mz) || !walkable(mx - 0.044, mz) || !walkable(mx + 0.044, mz) ||
              !walkable(mx, mz - 0.044) || !walkable(mx, mz + 0.044)) continue;
        }
        const ng = gridG[id] + ((dirsX[k] && dirsZ[k]) ? 1.41421356 : 1) * cell;
        if (ng >= gridG[nid]) continue;
        gridG[nid] = ng;
        gridParent[nid] = id;
        const hx2 = Math.hypot(goalCx - nx, goalCz - nz) * cell;
        heapSize = heapPush(nid, ng + hx2, heapSize);
        if (heapSize >= heapNode.length - 2) break;
      }
      if (heapSize >= heapNode.length - 2) break;
    }
    if (!found) return false;

    let nPath = 0, cur = goalId;
    while (cur !== actualStart && cur >= 0 && nPath < reversePath.length) {
      reversePath[nPath++] = cur;
      cur = gridParent[cur];
    }
    if (cur !== actualStart || !nPath) return false;
    routeCount = 0; routeAt = 0;
    ensureRouteCapacity(nPath);
    // String-pull across nearby grid nodes when the whole segment is clear.
    // This reduces sharp turns while preserving the 44 mm door clearance.
    let pathAt = 0;
    let fromX = w.x, fromZ = w.z;
    while (pathAt < nPath && routeCount < GRID_CAP) {
      let lastSafe = pathAt;
      let bestX = ox + (reversePath[nPath - 1 - pathAt] % cols) * cell;
      let bestZ = oz + ((reversePath[nPath - 1 - pathAt] / cols) | 0) * cell;
      lineStart.x = fromX; lineStart.z = fromZ;
      for (let k = pathAt; k < nPath; k++) {
        const id = reversePath[nPath - 1 - k];
        const x = ox + (id % cols) * cell;
        const z = oz + ((id / cols) | 0) * cell;
        if (Math.hypot(x - fromX, z - fromZ) > 1.65) break;
        if (!clearPetLine(lineStart, x, z)) break;
        let safe = true;
        const d = Math.hypot(x - fromX, z - fromZ);
        const checks = Math.max(1, Math.ceil(d / 0.10));
        const startDX = fromX - p.x, startDZ = fromZ - p.z;
        const startD2 = startDX * startDX + startDZ * startDZ;
        let priorD2 = startD2;
        for (let j = 1; j <= checks; j++) {
          const q = j / checks;
          const px = fromX + (x - fromX) * q - p.x;
          const pz = fromZ + (z - fromZ) * q - p.z;
          const pd2 = px * px + pz * pz;
          if (startD2 >= playerGap2 ? pd2 < playerGap2 : (pd2 < playerGap2 && pd2 + 1e-5 < priorD2)) { safe = false; break; }
          priorD2 = pd2;
        }
        if (!safe) break;
        lastSafe = k; bestX = x; bestZ = z;
      }
      routeX[routeCount] = bestX; routeZ[routeCount] = bestZ; routeCount++;
      fromX = bestX; fromZ = bestZ; pathAt = lastSafe + 1;
    }
    // Finish at the requested point when the short connector is clear.
    lineStart.x = fromX; lineStart.z = fromZ;
    if (routeCount && clearPetLine(lineStart, gx, gz)) {
      const dx = gx - p.x, dz = gz - p.z;
      if (dx * dx + dz * dz >= playerGap2) {
        routeX[routeCount - 1] = gx; routeZ[routeCount - 1] = gz;
      }
    }
    return routeCount > 0;
  }

  function planDirectOrGrid(gx, gz, p) {
    if (!walkable(gx, gz)) return false;
    if (lineOK(gx, gz, p, true)) {
      routeCount = 1; routeAt = 0; routeX[0] = gx; routeZ[0] = gz;
      return true;
    }
    if (planFloorRoute(gx, gz, p)) return true;
    return buildGridRoute(gx, gz, p);
  }

  function selectGoal(p, callGoal) {
    let n = 0;
    const fX = Math.sin(p.angle), fZ = Math.cos(p.angle);
    const rX = Math.cos(p.angle), rZ = -Math.sin(p.angle);
    if (callGoal) {
      const angles = [0, -0.35, 0.35, -0.70, 0.70, -1.05, 1.05];
      const radius = 0.86;
      for (let i = 0; i < angles.length; i++) {
        const a = p.angle + angles[i];
        const x = p.x + Math.sin(a) * radius;
        const z = p.z + Math.cos(a) * radius;
        const dx = x - p.x, dz = z - p.z;
        if (dx * dx + dz * dz < playerGap2 || !walkable(x, z)) continue;
        candX[n] = x; candZ[n] = z;
        candScore[n] = Math.abs(angles[i]) * 2.2 + Math.hypot(x - w.x, z - w.z) * 0.08;
        n++;
      }
    } else {
      for (let s = -1; s <= 1; s += 2) for (let b = -1; b <= 1; b += 2) {
        const x = p.x + rX * 0.82 * s + fX * 0.13 * b;
        const z = p.z + rZ * 0.82 * s + fZ * 0.13 * b;
        const dx = x - p.x, dz = z - p.z;
        if (dx * dx + dz * dz < playerGap2 || !walkable(x, z)) continue;
        candX[n] = x; candZ[n] = z;
        const oldBias = Number.isFinite(plannedX) ? Math.hypot(x - plannedX, z - plannedZ) * 0.22 : 0;
        candScore[n] = Math.hypot(x - w.x, z - w.z) + oldBias;
        n++;
      }
    }
    if (!n) return false;

    // First choose a clear path. This is the common case and avoids A* work.
    let best = -1, bestScore = Infinity;
    for (let i = 0; i < n; i++) {
      if (candScore[i] < bestScore && lineOK(candX[i], candZ[i], p, true)) {
        best = i; bestScore = candScore[i];
      }
    }
    if (best >= 0) {
      routeCount = 1; routeAt = 0; routeX[0] = candX[best]; routeZ[0] = candZ[best];
      plannedX = candX[best]; plannedZ = candZ[best];
      return true;
    }

    // If every direct line is blocked, try candidates in preference order.
    let tried = 0;
    while (tried < n) {
      best = -1; bestScore = Infinity;
      for (let i = 0; i < n; i++) {
        if (!(tried & (1 << i)) && candScore[i] < bestScore) { best = i; bestScore = candScore[i]; }
      }
      if (best < 0) break;
      tried |= 1 << best;
      if (planDirectOrGrid(candX[best], candZ[best], p)) {
        plannedX = candX[best]; plannedZ = candZ[best];
        return true;
      }
    }
    return false;
  }

  function setStop() {
    routeCount = 0; routeAt = 0;
  }

  function step(dt, player, call) {
    if (!player) return w;
    dt = Number.isFinite(dt) && dt > 0 ? Math.min(dt, 0.5) : 0;
    const p = player;
    const callNow = !!call;
    const newCall = callNow && !lastCall;
    if (newCall) {
      callPending = true;
      w.following = true;
    } else if (!w.following && !callNow) {
      callPending = false;
      setStop();
    }
    lastCall = callNow;
    mode = callPending ? 1 : 0;
    planClock += dt;

    const pdx = p.x - w.x, pdz = p.z - w.z;
    const playerDistance = Math.hypot(pdx, pdz);
    const playerAngle = Math.atan2(pdx, pdz);
    const playerTurn = Number.isFinite(plannedPA) ? Math.abs(wrapAngle(p.angle - plannedPA)) : Infinity;
    const playerMoved = Number.isFinite(plannedPX) ? Math.hypot(p.x - plannedPX, p.z - plannedPZ) : Infinity;
    const shouldFollow = w.following && (routeCount > 0 || playerDistance > 1.36);

    if (mode) {
      if (newCall || (routeCount > 0 && (playerMoved > 0.24 || playerTurn > 0.22)) ||
          (routeCount === 0 && planClock >= 0.65)) {
        const ok = selectGoal(p, true);
        plannedPX = p.x; plannedPZ = p.z; plannedPA = p.angle; planClock = 0;
        if (!ok) setStop();
      }
    } else if (shouldFollow) {
      if ((routeCount > 0 && (playerMoved > 0.34 || playerTurn > 0.30)) ||
          (routeCount === 0 && planClock >= 0.65)) {
        const ok = selectGoal(p, false);
        plannedPX = p.x; plannedPZ = p.z; plannedPA = p.angle; planClock = 0;
        if (!ok) setStop();
      }
    } else {
      if (routeCount) setStop();
      plannedPX = p.x; plannedPZ = p.z; plannedPA = p.angle;
    }

    // A call completes at the safe front spot, then keeps follow enabled.
    if (mode && routeCount > 0 && routeAt >= routeCount) {
      callPending = false; mode = 0; setStop();
    }

    if (!routeCount || routeAt >= routeCount) {
      const d = Math.min(1.15 * dt, w.speed);
      w.speed = Math.max(0, w.speed - d);
      const targetAngle = mode ? playerAngle : (playerDistance > 0.04 ? playerAngle : w.angle);
      w.angle = wrapAngle(w.angle + Math.max(-1.55 * dt, Math.min(1.55 * dt, wrapAngle(targetAngle - w.angle))));
      return w;
    }

    let left = dt;
    // Substeps keep position checks stable during a slow render frame.
    const steps = Math.max(1, Math.ceil(dt / 0.05));
    const sub = steps ? left / steps : 0;
    for (let it = 0; it < steps; it++) {
      if (routeAt >= routeCount) break;
      let dx = routeX[routeAt] - w.x, dz = routeZ[routeAt] - w.z;
      let dist = Math.hypot(dx, dz);
      while (dist < 0.035 && routeAt + 1 < routeCount) {
        routeAt++;
        dx = routeX[routeAt] - w.x; dz = routeZ[routeAt] - w.z;
        dist = Math.hypot(dx, dz);
      }
      if (dist < 0.035) { routeAt = routeCount; break; }
      const aim = Math.atan2(dx, dz);
      const turn = wrapAngle(aim - w.angle);
      w.angle = wrapAngle(w.angle + Math.max(-1.55 * sub, Math.min(1.55 * sub, turn)));
      const brake = 1.10;
      const align = Math.max(0, Math.cos(Math.min(Math.PI / 2, Math.abs(turn))));
      const wanted = Math.min(0.52, Math.sqrt(Math.max(0, 2 * brake * Math.max(0, dist - 0.03)))) * align;
      if (w.speed < wanted) w.speed = Math.min(wanted, w.speed + 0.72 * sub);
      else w.speed = Math.max(wanted, w.speed - brake * sub);
      const travel = w.speed * sub;
      const nx = w.x + Math.sin(w.angle) * travel;
      const nz = w.z + Math.cos(w.angle) * travel;
      const npx = nx - p.x, npz = nz - p.z;
      const nextP2 = npx * npx + npz * npz;
      const cpx = w.x - p.x, cpz = w.z - p.z;
      const currentP2 = cpx * cpx + cpz * cpz;
      if ((nextP2 < playerGap2 && (currentP2 >= playerGap2 || nextP2 < currentP2 - 1e-5)) ||
          !walkable(nx, nz) || !clearPetLine(w, nx, nz)) {
        w.speed = 0;
        routeCount = 0; routeAt = 0; planClock = 0;
        break;
      }
      w.x = nx; w.z = nz;
    }
    if (routeAt >= routeCount) {
      w.speed = 0;
      if (mode) { callPending = false; mode = 0; }
      setStop();
    }
    return w;
  }

  return w;
}

if (typeof module !== 'undefined' && module.exports) module.exports = { makeCorgiWalk };

export {makePembroke,corgiContact,makeDeckGait,makeCorgiWalk}
