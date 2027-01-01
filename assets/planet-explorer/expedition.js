// Version 1 saves keep Ember Ridge in the expedition root. Other sites use
// their own deposit record. Cargo stays separate for each resource.
window.MarsSites=(()=>{
 const site=(id,name,body,resource,seed,x,z,prefix='mars')=>Object.freeze({
  id,name,body,resource,...(seed===undefined?{}:{seed}),
  deposit:Object.freeze({id:prefix+':'+id+':'+resource+'-01',x,z,total:3})
 })
 const ridge=site('ember-ridge','Ember Ridge',499,'clay',760412,5.2,-5)
 const vale=site('cinder-vale','Cinder Vale',499,'clay',492817,-5.4,-10.2)
 const mirror=site('mirror-fault','Mirror Fault',502,'ice',502,5.4,-6,'europa')
 const nightfall=site('nightfall','Nightfall',111955,'carbon',111955,-5.4,-6,'bennu')
 const list=Object.freeze([ridge,vale])
 // Keep the authored API lists fixed. New catalogue sites use their own
 // registry so old callers keep the same list and lookup cost.
 const all=Object.freeze([...list,mirror,nightfall])
 const byId=new Map(all.map(s=>[s.id,s]))
 const byDepositId=new Map(all.map(s=>[s.deposit.id,s]))
 const byBody=new Map()
 for(const s of all){
  const group=byBody.get(s.body)||[]
  group.push(s)
  byBody.set(s.body,group)
 }
 for(const [body,group] of byBody)byBody.set(body,Object.freeze(group))
 const surfaceByBody=new Map()
 const registeredCatalogues=new WeakSet()
 const minedHistory=new WeakMap()
 const noSites=Object.freeze([])
 const empty=Object.freeze({mined:0,scanned:false})
 const find=id=>byId.get(id)
 const forBody=body=>byBody.get(body)||noSites
 const active=f=>find(f?.site===undefined?'ember-ridge':f.site)
 const record=(f,s)=>{
  if(!f||!s)return empty
  if(s===ridge)return f
  const deposits=f.deposits
  return deposits&&typeof deposits==='object'&&Object.hasOwn(deposits,s.deposit.id)?deposits[s.deposit.id]:empty
 }
 function read(f,id){
  const s=typeof id==='string'?find(id):id
  if(!s||byId.get(s.id)!==s)return empty
  const value=record(f,s)
  return {mined:value.mined,scanned:value.scanned}
 }
 const available=(f,s)=>record(f,s).mined<s.deposit.total
 function preferred(f,body=499){
  const choices=forBody(body)
  if(!choices.length)return undefined
  const here=active(f)
  const current=here?.body===body?here:undefined
  if(current&&available(f,current))return current.id
  return (choices.find(s=>available(f,s))||current||choices[0]).id
 }
 const exhausted=(f,body=499)=>!forBody(body).some(s=>available(f,s))
 const totalMined=(f,body=499)=>forBody(body).reduce((total,s)=>total+record(f,s).mined,0)
 const anyScan=(f,body=499)=>forBody(body).some(s=>record(f,s).scanned)
 function anyMined(f){
  if(!f||typeof f!=='object')return false
  if(Number(f.mined)>0)return true
  const deposits=f.deposits
  if(!deposits||typeof deposits!=='object')return false
  if(minedHistory.has(deposits))return minedHistory.get(deposits)
  let mined=false
  for(const key of Object.keys(deposits)){
   const site=byDepositId.get(key)
   if(site&&Number(deposits[key]?.mined)>0){mined=true;break}
  }
  minedHistory.set(deposits,mined)
  return mined
 }
 const count=(n,max=3)=>Number.isInteger(n)&&n>=0&&n<=max
 const cargo=(f,resource)=>f?.[resource]===undefined?0:f[resource]
 function claySources(f){
  const amount=cargo(f,'clay')
  if(!count(amount))return []
  const unknown=()=>Array(amount).fill(null)
  const saved=f?.claySources
  if(saved===undefined)return unknown()
  if(!Array.isArray(saved)||saved.length!==amount)return unknown()
  const claimed=new Map()
  for(const id of saved){
   if(id===null)continue
   const s=find(id)
   if((s!==ridge&&s!==vale)||s.resource!=='clay')return unknown()
   const total=(claimed.get(id)||0)+1
   const mined=record(f,s).mined
   if(!count(mined,s.deposit.total)||total>mined)return unknown()
   claimed.set(id,total)
  }
  return saved.slice()
 }
 function resourceMined(f,resource){
  let total=0
  for(const s of all)if(s.resource===resource)total+=record(f,s).mined
  // Core deposits can span a large catalogue. Walk only saved deposit rows.
  if(resource==='core'&&f?.deposits&&typeof f.deposits==='object'){
   for(const key of Object.keys(f.deposits)){
    const s=byDepositId.get(key)
    if(s?.resource==='core')total+=f.deposits[key]?.mined||0
   }
  }
  return total
 }
 const bodyName=body=>typeof body?.name==='string'?body.name.trim():''
 // An unrecognised host cannot turn an extrasolar satellite into a
 // landing site. Names match the parent field in this Solar System list.
 const moonParents=new Set(['Mercury','Venus','Earth','Mars','Jupiter','Saturn','Uranus','Neptune','Pluto'])
 function eligible(body){
  if(!body||typeof body!=='object'||body.label!==undefined||body.star||body.bd||body.exo||body.host||
     !Number.isSafeInteger(body.id)||body.id<=0||!Number.isFinite(body.r)||body.r<=0)return false
  const name=bodyName(body),kind=typeof body.kind==='string'?body.kind:''
  if(!name||/unknown/i.test(name+' '+kind)||/giant/i.test(kind))return false
  if(body.moon===true?!moonParents.has(body.parent):body.parent!=='Sol')return false
  if(body.comet===true){
   const number=typeof body.number==='string'?body.number:''
   return !/lost\s+comet/i.test(kind)&&!number.endsWith('D')&&/periodic\s+comet/i.test(kind)
  }
  return /^(rocky\s+planet|(?:rocky|icy|volcanic)\s+moon|dwarf\s+planet|trans-neptunian\s+object|asteroid|centaur|jupiter\s+trojan)(?:\b|\s|·)/i.test(kind)
 }
 function terrainFor(body){
  const name=bodyName(body).toLowerCase(),kind=String(body.kind||'').toLowerCase()
  if(name==='earth')return 'earth'
  if(name==='venus')return 'venus'
  if(name==='titan')return 'titan'
  if(/volcanic/.test(kind)||name==='io')return 'volcanic'
  if(body.comet||body.far||/icy|trans-neptunian/.test(kind))return 'ice'
  return 'rock'
 }
 function registerSurfaces(solar){
  if(!Array.isArray(solar))return 0
  if(registeredCatalogues.has(solar))return 0
  registeredCatalogues.add(solar)
  let added=0
  for(const body of solar){
   if(!eligible(body)||byBody.has(body.id))continue
   const id='surface-'+body.id
   if(byId.has(id))continue
   const name=bodyName(body)
   const surface=Object.freeze({
    id,name:'Survey ridge',body:body.id,resource:'core',world:name,radius:body.r,
    terrain:terrainFor(body),seed:body.id,
    deposit:Object.freeze({id:'surface:'+body.id+':core-01',x:-5.4,z:-6,total:3})
   })
   byId.set(surface.id,surface)
   byDepositId.set(surface.deposit.id,surface)
   byBody.set(surface.body,Object.freeze([surface]))
   surfaceByBody.set(surface.body,surface)
   added++
  }
  return added
 }
 function valid(f){
  try{
   if(f?.relayUsed!==undefined&&typeof f.relayUsed!=='boolean')return false
   if(f?.oxygen!==undefined&&(!Number.isFinite(f.oxygen)||f.oxygen<0||f.oxygen>100))return false
   if(!f||typeof f!=='object'||Array.isArray(f)||!active(f)||
      !count(f.clay)||!count(f.mined,ridge.deposit.total)||typeof f.scanned!=='boolean')return false
   for(const resource of ['ice','carbon']){
    const amount=cargo(f,resource)
    if(!count(amount)||amount>resourceMined(f,resource))return false
   }
   if(f.clay>resourceMined(f,'clay'))return false
   const core=cargo(f,'core')
   if(!count(core)||core>resourceMined(f,'core'))return false
   if(f.coreSources!==undefined){
    if(!Array.isArray(f.coreSources)||f.coreSources.length!==core)return false
    const sourced=new Map()
    for(const body of f.coreSources){
     if(!Number.isSafeInteger(body)||body<=0||!surfaceByBody.has(body))return false
     const amount=(sourced.get(body)||0)+1
     if(amount>record(f,surfaceByBody.get(body)).mined)return false
     sourced.set(body,amount)
    }
   }else if(core!==0)return false
   if(f.deposits!==undefined){
    if(!f.deposits||typeof f.deposits!=='object'||Array.isArray(f.deposits))return false
    for(const [key,value] of Object.entries(f.deposits)){
     const s=byDepositId.get(key)
     if(!s||s===ridge||!value||typeof value!=='object'||Array.isArray(value)||
        !count(value.mined,s.deposit.total)||typeof value.scanned!=='boolean'||
        (value.mined>0&&!value.scanned))return false
    }
   }
   return true
  }catch{
   return false
  }
 }
 // Return a new patch and new deposit map. A failed save can then restore the
 // original top-level field without changing any nested record.
 function patch(f,s,change){
  if(typeof s==='string')s=find(s)
  if(!s||byId.get(s.id)!==s||!change||typeof change!=='object'||Array.isArray(change))return change
  const next={...change}
  if(Array.isArray(next.coreSources))next.coreSources=next.coreSources.slice()
  if(s.resource==='clay'&&Array.isArray(next.claySources))next.claySources=next.claySources.slice()
  if(s.resource!=='clay'&&Object.hasOwn(next,'clay')){
   next[s.resource]=next.clay
   delete next.clay
  }
  if(s.resource==='core'&&Object.hasOwn(next,'core')&&!Object.hasOwn(next,'coreSources')){
   const sources=Array.isArray(f?.coreSources)?f.coreSources:[]
   const prior=cargo(f,'core')
   if(count(next.core)&&count(prior)){
    const delta=next.core-prior
    if(delta>0)next.coreSources=[...sources,...Array(delta).fill(s.body)]
    else if(delta<0)next.coreSources=sources.slice(Math.min(sources.length,-delta))
    else if(f?.coreSources!==undefined)next.coreSources=sources.slice()
   }else if(f?.coreSources!==undefined)next.coreSources=sources.slice()
  }
  if(s.resource==='clay'&&active(f)===s&&Object.hasOwn(next,'clay')&&Object.hasOwn(next,'mined')&&valid(f)){
   const old=record(f,s),clayDelta=next.clay-cargo(f,'clay'),minedDelta=next.mined-old.mined
   const scanned=Object.hasOwn(next,'scanned')?next.scanned:old.scanned
   if(count(cargo(f,'clay'))&&count(next.clay)&&count(old.mined,s.deposit.total)&&
      count(next.mined,s.deposit.total)&&clayDelta>0&&clayDelta===minedDelta&&scanned===true){
    next.claySources=[...claySources(f),...Array(clayDelta).fill(s.id)]
   }
  }
  if(s===ridge)return next
  if(!Object.hasOwn(next,'mined')&&!Object.hasOwn(next,'scanned'))return next
  const old=record(f,s)
  const {mined=old.mined,scanned=old.scanned,...rest}=next
  return {...rest,deposits:{...(f?.deposits||{}),[s.deposit.id]:{...old,mined,scanned}}}
 }
 return Object.freeze({list,all,find,forBody,active,preferred,read,exhausted,totalMined,anyScan,anyMined,claySources,valid,patch,registerSurfaces})
})()


// Coordinates local scenes with Aster's orbital simulation. The orbital pose
// stays parked while the surface uses metres relative to the lander.
window.installExpedition = function installExpedition(api) {
 const {renderer,T,field,mobile,saveState,tell}=api
 const host=document.createElement('div')
 host.id='expedition'; host.hidden=true
 document.body.append(host)
 const canvas=renderer.domElement
 const notice=document.createElement('div')
 notice.id='graphicsNotice';notice.hidden=true;notice.setAttribute('role','alert')
 notice.textContent='Graphics paused. Waiting for the display to recover…'
 document.body.append(notice)
 let scene=null,sceneName='',paused=false
 // A pointer that starts as a drag cannot activate a HUD button on release.
 let press=null
 document.addEventListener('pointerdown',event=>{
  const button=event.target.closest('#expedition button,#pieceSave,#place,#clayRecipe')
  if(button)press={id:event.pointerId,button,x:event.clientX,y:event.clientY,moved:false}
 },true)
 document.addEventListener('pointermove',event=>{
  if(press?.id===event.pointerId&&Math.hypot(press.x-event.clientX,press.y-event.clientY)>10)press.moved=true
 },true)
 document.addEventListener('click',event=>{
  if(event.detail&&press?.moved&&press.button.contains(event.target)){
   event.preventDefault()
   event.stopImmediatePropagation()
  }
  press=null
 },true)
const createSuitSound = (function () {
  'use strict';

  var profiles = {
    mars: {
      stepGain: 0.074,
      stepAttack: 0.004,
      stepTail: 0.165,
      stepBands: [
        { frequency: 118, q: 0.62, weight: 0.53 },
        { frequency: 510, q: 0.78, weight: 0.35 },
        { frequency: 1450, q: 0.86, weight: 0.15 }
      ],
      drillGain: 0.026,
      drillBands: [
        { frequency: 108, q: 0.58, weight: 0.53 },
        { frequency: 390, q: 0.72, weight: 0.34 },
        { frequency: 1050, q: 0.82, weight: 0.15 }
      ]
    },
    europa: {
      stepGain: 0.071,
      stepAttack: 0.003,
      stepTail: 0.132,
      stepBands: [
        { frequency: 154, q: 0.66, weight: 0.40 },
        { frequency: 790, q: 0.88, weight: 0.40 },
        { frequency: 2380, q: 0.92, weight: 0.23 }
      ],
      drillGain: 0.024,
      drillBands: [
        { frequency: 132, q: 0.62, weight: 0.40 },
        { frequency: 610, q: 0.78, weight: 0.40 },
        { frequency: 1710, q: 0.88, weight: 0.20 }
      ]
    },
    bennu: {
      stepGain: 0.068,
      stepAttack: 0.005,
      stepTail: 0.184,
      stepBands: [
        { frequency: 84, q: 0.58, weight: 0.66 },
        { frequency: 325, q: 0.76, weight: 0.31 },
        { frequency: 890, q: 0.80, weight: 0.11 }
      ],
      drillGain: 0.023,
      drillBands: [
        { frequency: 76, q: 0.55, weight: 0.64 },
        { frequency: 275, q: 0.70, weight: 0.31 },
        { frequency: 720, q: 0.78, weight: 0.12 }
      ]
    }
  };

  function clamp(value, low, high) {
    value = Number(value);
    if (!Number.isFinite(value)) return low;
    return value < low ? low : value > high ? high : value;
  }

  function profileFor(body) {
    var id = Number(body);
    var name = typeof body === 'string' ? body.toLowerCase() : '';
    if (id === 502 || name === 'europa' || name === 'ice') return profiles.europa;
    if (id === 111955 || name === 'bennu' || name === 'carbon') return profiles.bennu;
    return profiles.mars;
  }

  function createSuitSound(context, body) {
    if (!context || typeof context.createGain !== 'function' ||
        typeof context.createBuffer !== 'function' ||
        typeof context.createBufferSource !== 'function' ||
        typeof context.createBiquadFilter !== 'function' ||
        typeof context.createStereoPanner !== 'function') {
      throw new TypeError('createSuitSound needs a Web Audio context');
    }

    var profile = profileFor(body);
    var isDisposed = false;
    var isClosed = context.state === 'closed';
    var voices = new Set();
    var nextSeed = 0x2f6e2b1;
    var drillLoad = 0;
    var drillPan = 0;
    var noiseBuffer = null;
    var drillSource = null;
    var drillPanner = null;
    var drillGain = null;
    var drillNodes = [];
    var stateListener = null;
    var output = context.createGain();
    output.gain.value = 1;
    if (context.destination) output.connect(context.destination);

    function running() {
      return !isDisposed && !isClosed &&
        (typeof context.state !== 'string' || context.state === 'running');
    }

    function setAt(parameter, value, time) {
      if (parameter && typeof parameter.setValueAtTime === 'function') {
        parameter.setValueAtTime(value, time);
      } else if (parameter) {
        parameter.value = value;
      }
    }

    function cancel(parameter, time) {
      if (parameter && typeof parameter.cancelScheduledValues === 'function') {
        parameter.cancelScheduledValues(time);
      }
    }

    function ramp(parameter, value, time, duration) {
      if (!parameter) return;
      var current = Number(parameter.value);
      if (!Number.isFinite(current)) current = value;
      if (typeof parameter.cancelAndHoldAtTime === 'function') {
        parameter.cancelAndHoldAtTime(time);
      } else {
        cancel(parameter, time);
        setAt(parameter, current, time);
      }
      if (typeof parameter.linearRampToValueAtTime === 'function') {
        parameter.linearRampToValueAtTime(value, time + duration);
      } else {
        setAt(parameter, value, time + duration);
      }
    }

    function rampToSilence(parameter, time, duration) {
      ramp(parameter, 0.00001, time, duration);
      setAt(parameter, 0, time + duration);
    }

    function setSilent(parameter, time) {
      if (!parameter) return;
      cancel(parameter, time);
      setAt(parameter, 0, time);
    }

    function safeDisconnect(node) {
      if (!node || typeof node.disconnect !== 'function') return;
      try { node.disconnect(); } catch (ignore) { /* Already disconnected. */ }
    }

    function seedRandom() {
      nextSeed ^= nextSeed << 13;
      nextSeed ^= nextSeed >>> 17;
      nextSeed ^= nextSeed << 5;
      return (nextSeed >>> 0) / 4294967296;
    }

    function makeNoiseBuffer() {
      var sampleRate = Number(context.sampleRate) || 48000;
      var length = Math.max(2048, Math.min(24000, Math.floor(sampleRate * 0.42)));
      var buffer = context.createBuffer(1, length, sampleRate);
      var samples = buffer.getChannelData(0);
      for (var i = 0; i < length; i++) samples[i] = seedRandom() * 2 - 1;
      // Blend the last few samples into the first ones to reduce loop clicks.
      var blendLength = Math.min(256, Math.floor(length / 8));
      for (var j = 0; j < blendLength; j++) {
        var amount = (j + 1) / blendLength;
        var tail = length - blendLength + j;
        samples[tail] = samples[tail] * (1 - amount) + samples[j] * amount;
      }
      return buffer;
    }

    function noise() {
      if (!noiseBuffer) noiseBuffer = makeNoiseBuffer();
      return noiseBuffer;
    }

    function makePanner(side, time) {
      var panner = context.createStereoPanner();
      setAt(panner.pan, clamp(side, -1, 1), time);
      panner.connect(output);
      return panner;
    }

    function makeBand(source, destination, band, time, nodes) {
      var filter = context.createBiquadFilter();
      var layer = context.createGain();
      filter.type = 'bandpass';
      setAt(filter.frequency, band.frequency, time);
      setAt(filter.Q, band.q, time);
      setAt(layer.gain, band.weight, time);
      source.connect(filter);
      filter.connect(layer);
      layer.connect(destination);
      nodes.push(filter, layer);
    }

    function forgetVoice(voice) {
      if (!voice || voice.forgotten) return;
      voice.forgotten = true;
      voices.delete(voice);
      for (var i = 0; i < voice.nodes.length; i++) safeDisconnect(voice.nodes[i]);
    }

    function endVoice(voice, duration, hard) {
      if (!voice || voice.forgotten) return;
      var now = Number(context.currentTime) || 0;
      if (hard || !running()) {
        setSilent(voice.envelope.gain, now);
        try { voice.source.stop(now); } catch (ignore) { /* The source may have ended. */ }
        forgetVoice(voice);
        return;
      }
      ramp(voice.envelope.gain, 0.00001, now, duration);
      voice.endAt = now + duration + 0.012;
      try { voice.source.stop(voice.endAt); } catch (ignore) { /* The source may have ended. */ }
    }

    function makeDrillLoop() {
      if (isClosed) return;
      var now = Number(context.currentTime) || 0;
      var source = context.createBufferSource();
      var gain = context.createGain();
      var panner = context.createStereoPanner();
      source.buffer = noise();
      source.loop = true;
      gain.gain.value = 0;
      panner.pan.value = 0;
      for (var i = 0; i < profile.drillBands.length; i++) {
        makeBand(source, gain, profile.drillBands[i], now, drillNodes);
      }
      gain.connect(panner);
      panner.connect(output);
      drillNodes.push(source, gain, panner);
      drillSource = source;
      drillGain = gain;
      drillPanner = panner;
      source.start(now);
    }

    function muteForSuspension() {
      var now = Number(context.currentTime) || 0;
      drillLoad = 0;
      if (drillGain) setSilent(drillGain.gain, now);
      voices.forEach(function (voice) { endVoice(voice, 0, true); });
    }

    if (!isClosed) makeDrillLoop();
    if (context && typeof context.addEventListener === 'function') {
      stateListener = function () {
        if (context.state === 'closed') isClosed = true;
        if (!running()) muteForSuspension();
      };
      context.addEventListener('statechange', stateListener);
    }

    function step(side, impact) {
      if (!running()) return;
      impact = clamp(impact, 0, 1);
      if (impact <= 0 || voices.size >= 4) return;

      var now = Number(context.currentTime) || 0;
      var tail = profile.stepTail;
      var source = context.createBufferSource();
      var envelope = context.createGain();
      var panner = makePanner(side, now);
      var nodes = [source, envelope, panner];
      source.buffer = noise();
      for (var i = 0; i < profile.stepBands.length; i++) {
        makeBand(source, envelope, profile.stepBands[i], now, nodes);
      }
      envelope.connect(panner);
      setAt(envelope.gain, 0.00001, now);
      envelope.gain.linearRampToValueAtTime(profile.stepGain * impact, now + profile.stepAttack);
      envelope.gain.exponentialRampToValueAtTime(0.00001, now + tail);

      startVoice(source, envelope, nodes, now, tail);
    }

    // Short filtered noise in the suit headset. Only a committed result
    // produces the return pulse. Reuse the step buffer and voice limit.
    function scan(confirmed, pan) {
      if (!running() || voices.size >= 4) return;
      var now = Number(context.currentTime) || 0;
      var tail = confirmed ? 0.19 : 0.13;
      var source = context.createBufferSource();
      var filter = context.createBiquadFilter();
      var envelope = context.createGain();
      var panner = makePanner(pan, now);
      source.buffer = noise();
      filter.type = 'bandpass';
      setAt(filter.Q, 13, now);
      setAt(filter.frequency, confirmed ? 2800 : 590, now);
      filter.frequency.exponentialRampToValueAtTime(confirmed ? 810 : 2200, now + tail * .75);
      source.connect(filter);
      filter.connect(envelope);
      envelope.connect(panner);
      setAt(envelope.gain, 0.00001, now);
      envelope.gain.linearRampToValueAtTime(confirmed ? .104 : .082, now + .012);
      envelope.gain.linearRampToValueAtTime(.062, now + tail * .55);
      envelope.gain.exponentialRampToValueAtTime(.00001, now + tail);
      startVoice(source, envelope, [source, filter, envelope, panner], now, tail);
    }

    function startVoice(source, envelope, nodes, now, tail) {
      var voice = {
        source: source,
        envelope: envelope,
        nodes: nodes,
        endAt: now + tail + 0.012,
        forgotten: false
      };
      voices.add(voice);
      source.onended = function () { forgetVoice(voice); };
      var offsetMax = Math.max(0, source.buffer.duration - tail - 0.025);
      var offset = seedRandom() * offsetMax;
      try {
        source.start(now, offset);
        source.stop(voice.endAt);
      } catch (error) {
        forgetVoice(voice);
      }
    }

    function drill(load, pan) {
      if (isDisposed) return;
      load = clamp(load, 0, 1);
      pan = clamp(pan, -1, 1);
      if (!running()) {
        drillLoad = 0;
        if (drillGain) setSilent(drillGain.gain, Number(context.currentTime) || 0);
        return;
      }
      var now = Number(context.currentTime) || 0;
      var loadChanged = Math.abs(load - drillLoad) >= 0.012 || (load === 0 && drillLoad > 0);
      var panChanged = Math.abs(pan - drillPan) >= 0.015;
      if (!loadChanged && !panChanged) return;
      drillLoad = load;
      drillPan = pan;
      if (drillPanner && panChanged) ramp(drillPanner.pan, pan, now, 0.055);
      if (drillGain && loadChanged) {
        if (load === 0) rampToSilence(drillGain.gain, now, 0.045);
        else ramp(drillGain.gain, profile.drillGain * load, now, 0.075);
      }
    }

    function stop() {
      if (isDisposed) return;
      var now = Number(context.currentTime) || 0;
      drillLoad = 0;
      if (drillGain) {
        if (running()) rampToSilence(drillGain.gain, now, 0.045);
        else setSilent(drillGain.gain, now);
      }
      voices.forEach(function (voice) { endVoice(voice, 0.025, false); });
    }

    function dispose() {
      if (isDisposed) return;
      stop();
      isDisposed = true;
      if (stateListener && typeof context.removeEventListener === 'function') {
        context.removeEventListener('statechange', stateListener);
      }
      var now = Number(context.currentTime) || 0;
      if (drillGain) setSilent(drillGain.gain, now);
      if (drillSource) {
        try { drillSource.stop(now); } catch (ignore) { /* The source may have ended. */ }
      }
      voices.forEach(function (voice) { endVoice(voice, 0, true); });
      for (var i = 0; i < drillNodes.length; i++) safeDisconnect(drillNodes[i]);
      drillNodes.length = 0;
      safeDisconnect(output);
      drillSource = null;
      drillGain = null;
      drillPanner = null;
      noiseBuffer = null;
    }

    return { step: step, drill: drill, scan: scan, stop: stop, dispose: dispose };
  }

  return createSuitSound;
})();

 // Suit vibration is separate from the ship mixer, which fades on landing.
 // A restored save waits for input before it can open an audio context.
 function surfaceAudio(body){
  let engine=null,button=null,root=null,failed=false,interrupted=false
  function unlock(){
   if(failed||document.hidden||!api.soundEnabled())return
   try{
    interrupted=false
    const context=api.soundContext()
    if(context)engine??=createSuitSound(context,body)
   }catch(error){
    failed=true
    button.disabled=true
    button.title='Sound unavailable'
   }
  }
  function paint(){
   const on=api.soundEnabled()
   button.setAttribute('aria-pressed',String(on))
   button.title=on?'Mute game':'Enable sound'
   button.innerHTML=api.soundIcon()
  }
  function toggle(event){
   const on=!api.soundEnabled()
   api.setSound(on)
   paint()
   if(on)unlock()
   else{engine?.dispose();engine=null}
   if(event.detail)root.focus({preventScroll:true})
  }
  return {
   attach(element){
    root=element
    const pack=root.querySelector('.px-mars-pack')
    if(!pack||!window.AudioContext||!api.soundEnabled)return
    button=document.createElement('button')
    button.type='button'
    button.className='px-mars-sound'
    button.setAttribute('aria-label','Game sound')
    paint()
    pack.append(button)
    button.addEventListener('click',toggle)
    root.addEventListener('pointerdown',unlock,true)
    window.addEventListener('keydown',unlock,true)
    if(navigator.userActivation?.isActive)unlock()
   },
   step(side,impact){if(!interrupted&&!document.hidden)engine?.step(side,impact)},
   scan(confirmed,pan){if(!interrupted&&!document.hidden)engine?.scan(confirmed,pan)},
   drill(load,pan){if(!interrupted&&!document.hidden)engine?.drill(load,pan)},
   interrupt(){interrupted=true;engine?.stop()},
   stop(){engine?.stop()},
   dispose(){
    root?.removeEventListener('pointerdown',unlock,true)
    window.removeEventListener('keydown',unlock,true)
    button?.removeEventListener('click',toggle)
    engine?.dispose()
    engine=null
   }
  }
 }
 function reset(keepRoute=false){
  api.dropInputs()
  scene?.resetInput(keepRoute)
 }
 function dispose(){
  reset()
  scene?.dispose()
  renderer.renderLists.dispose()
  scene=null;sceneName=''
  host.replaceChildren()
  host.hidden=true
  document.body.classList.remove('onExpedition')
  renderer.setRenderTarget(null)
  api.refresh()
 }
 function depart(){
  dispose()
  api.depart()
  const returnFocus=document.querySelector('#missionRibbon button')
  if(returnFocus)returnFocus.focus({preventScroll:true})
 }
 function leave(abort){
  const fitting=api.pendingLens?.()
  if(!saveState({phase:'orbit',x:0,z:0,yaw:0}))return false
  depart()
  if(fitting)return tell('Scanner fitted · Wider aim · 1.10 s per scan')
  // The focused flight button already shows the first planter action.
  // Announce the cargo without drawing a second label over that button.
  const site=window.MarsSites.active(field)
  if(!abort&&site.body===301&&api.sunline?.()?.minute?.read()?.stage==='return')return tell('Readings saved · Report to Dr Cole')
  if(!abort&&site.body===301&&api.sunline?.()?.done())return tell('Relay online · Report to Sol')
  if(!abort&&site.body!==499){
   const messages={
    ice:'Ice aboard · Quests → Make ice light',
    carbon:site.body===111955&&api.carbonReady?.()?'Carbon aboard · Quests → Carbon Return':'Carbon aboard · Quests → Make charcoal stool',
    core:'Core aboard · Quests → Sample display'
   }
   const aboard=site.resource==='core'?field.coreSources?.includes(site.body):field[site.resource]
   return tell(aboard?(messages[site.resource]||'Resource aboard'):'Back in orbit')
  }
  const message=abort?'Descent cancelled · Back in orbit':field.clay?'Clay aboard · Open Cabin to make a planter':'Back in Mars orbit'
  if(!abort&&field.starter&&field.clay){
   const status=document.getElementById('toast')
   status.classList.remove('show')
   status.textContent=message
  }else tell(message)
  return true
 }
 function enter(which){
  if(scene||paused)return
  api.park()
  reset()
  host.hidden=false
  document.body.classList.add('onExpedition')
  sceneName=which
  try{
   const sites=window.MarsSites,site=sites.active(field),seam=sites.read(field,site.id)
   const checkpoint=patch=>saveState(sites.patch(field,site,patch))
   const suit=surfaceAudio(site.body)
   scene=window.createMars({suit,T,renderer,host,field,site,seam,fieldDye:api.fieldDye?.(),sunline:site.body===301?api.sunline?.():null,scaleJob:api.scaleJob,steadyScan:api.steadyScan?.(),report:data=>api.report(site,data),saveState:checkpoint,leave,tell,mobile,lookSpeed:api.lookSpeed(),approach:api.makeApproach()})
   const controls=host.querySelector('.px-mars')
   if(controls){controls.focus({preventScroll:true});suit.attach(controls)}
  }catch(error){
   depart()
   tell('Could not open this scene. Your progress is saved.')
   console.error(error)
  }
 }
 function land(id=window.MarsSites.preferred(field)){
  if(scene||paused)return
  const site=window.MarsSites.find(id)
  if(!site||!api.canLand(site.body))return tell('Choose a landing site.')
  if(saveState({site:site.id,phase:'descent',x:0,z:0,yaw:Math.atan2(site.deposit.x,-site.deposit.z)}))enter('mars')
 }
 // Diagnostics use fixed state buckets and a rolling interval window.
 // They run only when the URL contains ?diagnostics.
 const key='PlanetExplorer.display.1', debug=new URLSearchParams(location.search).has('diagnostics')
 let previous=null,lastState='',losses=0,restores=0,buffer='',resizes=0,targets=0
 let passes=0,calls=0,dimensions=debug?new WeakMap():null
 let switches=0,frameSwitches=0,uniqueTargets=0,offscreen=0,largestTargetPixels=0
 let blockMs=0,blockIntervals=0
 try{previous=JSON.parse(sessionStorage.getItem(key))}catch{}
 const stateNames=['loading','hidden','paused','boarding','flight','cabin','panel','expedition','other']
 const intervalStepMs=.5,intervalLimitMs=500,intervalBinCount=intervalLimitMs/intervalStepMs+1
 function freshStats(){
  return {callbacks:0,activeCount:0,idleCallbacks:0,intervalCount:0,elapsedMs:0,
   stallsOver50Ms:0,stallsOver250Ms:0,maxIntervalMs:0,peakPasses:0,peakDrawCalls:0,
   peakGeometries:0,peakTextures:0,
   blocks:0,slowBlocks:0,lowestFps:null,blockCoverageMs:0,
   offscreenPasses:0,peakTargetSwitches:0,bins:new Uint32Array(intervalBinCount)}
 }
 const runStats=debug?freshStats():null,stateStats=debug?Object.create(null):null
 if(debug)for(const name of stateNames)stateStats[name]=freshStats()
 const recent=debug?new Array(300):null
 let recentCount=0,recentNext=0,lastDrawAt=0,lastDrawState='',lastCycleState='',lastPhase=''
 let hiddenSince=debug&&document.hidden?performance.now():null,hiddenTotalMs=0
 let pausedSince=null,pausedTotalMs=0
 const runStartedAt=debug?performance.now():0,runStartedWall=debug?Date.now():0
 const nav=debug?performance.getEntriesByType('navigation')[0]:null
 let loadComplete=debug&&document.readyState==='complete'
 let loadAt=loadComplete?(nav&&nav.loadEventEnd>0?nav.loadEventEnd:performance.now()):null
 const interruptions=debug?{hidden:0,visible:0,blur:0,focus:0,pagehide:0,pageshow:0,
  resize:0,orientationEvent:0,orientation:0,contextLost:0,contextRestored:0}:null
 function orientationName(){
  return window.innerWidth>=window.innerHeight?'landscape':'portrait'
 }
 const orientation=debug?{initial:orientationName(),current:orientationName(),changes:0,counts:Object.create(null)}:null
 if(debug)orientation.counts[orientation.current]=1
 let sample={}
 function noteOrientation(){
  const next=orientationName()
  if(next===orientation.current)return
  orientation.current=next;orientation.changes++;interruptions.orientation++
  orientation.counts[next]=(orientation.counts[next]||0)+1
 }
 // A queued animation callback can carry a timestamp from before the tab resumed.
 let resumeAfter=-Infinity
 function interruptFrames(){
  resumeAfter=performance.now()
  resetActiveBaseline()
  lastCycleState=''
  passes=calls=frameSwitches=offscreen=0
 }
 function resetActiveBaseline(){
  lastDrawAt=0;lastDrawState='';blockMs=blockIntervals=0
 }
 // Only consecutive active draws within one phase can form a block.
 // End at the first complete interval past one second. Keep the actual
 // elapsed time, including a slow frame. A partial block is not scored.
 function recordBlock(stats,fps){
  stats.blocks++;stats.blockCoverageMs+=blockMs
  if(fps<30)stats.slowBlocks++
  if(stats.lowestFps===null||fps<stats.lowestFps)stats.lowestFps=fps
 }
 function classify(state){
  if(document.hidden)return 'hidden'
  if(paused)return 'paused'
  if(!loadComplete)return 'loading'
  if(state==='boarding')return 'boarding'
  if(scene)return 'expedition'
  if(state==='flight'||state==='cabin')return state
  return state?'panel':'other'
 }
 function addInterval(stats,ms){
  stats.intervalCount++;stats.elapsedMs+=ms
  const bin=Math.min(intervalBinCount-1,Math.ceil(ms/intervalStepMs))
  stats.bins[bin]++
  if(ms>stats.maxIntervalMs)stats.maxIntervalMs=ms
  if(ms>50)stats.stallsOver50Ms++
  if(ms>250)stats.stallsOver250Ms++
 }
 function percentile95(stats){
  if(!stats.intervalCount)return null
  const goal=Math.ceil(stats.intervalCount*.95)
  let total=0
  for(let i=0;i<stats.bins.length;i++){
   total+=stats.bins[i]
   if(total>=goal)return Math.min(intervalLimitMs,i*intervalStepMs)
  }
  return null
 }
 function compactStats(stats){
  return {callbacks:stats.callbacks,activeCount:stats.activeCount,idleCallbacks:stats.idleCallbacks,
   intervalCount:stats.intervalCount,elapsedMs:Math.round(stats.elapsedMs*10)/10,
   p95Ms:percentile95(stats),p95ResolutionMs:intervalStepMs,p95Capped:!!stats.intervalCount&&stats.bins[intervalBinCount-1]>stats.intervalCount*.05,
   fps:stats.elapsedMs?Math.round(stats.intervalCount*100000/stats.elapsedMs)/100:null,
   stallsOver50Ms:stats.stallsOver50Ms,stallsOver250Ms:stats.stallsOver250Ms,
   maxIntervalMs:Math.round(stats.maxIntervalMs*10)/10,peakPasses:stats.peakPasses,
   blocks:stats.blocks,slowBlocks:stats.slowBlocks,lowestFps:stats.lowestFps,
   blockCoverageMs:Math.round(stats.blockCoverageMs*10)/10,
   offscreenPasses:stats.offscreenPasses,peakTargetSwitches:stats.peakTargetSwitches,
   peakDrawCalls:stats.peakDrawCalls,peakGeometries:stats.peakGeometries,peakTextures:stats.peakTextures}
 }
 function duration(total,since,now){return Math.round((total+(since===null?0:Math.max(0,now-since)))*10)/10}
 function summarySnapshot(now){
  const states=Object.create(null)
  for(const name of stateNames)states[name]=compactStats(stateStats[name])
  const pageLoadMs=loadComplete&&loadAt!==null?Math.max(0,loadAt-(nav?.startTime||0)):null
  return {
   startedAt:runStartedWall,wallElapsedMs:Math.round((now-runStartedAt)*10)/10,
   run:compactStats(runStats),states,
   loading:{complete:loadComplete,pageLoadMs:pageLoadMs===null?null:Math.round(pageLoadMs),
    responseMs:nav&&nav.responseEnd>0?Math.round(nav.responseEnd-nav.startTime):null,
    domInteractiveMs:nav&&nav.domInteractive>0?Math.round(nav.domInteractive-nav.startTime):null,
    domContentLoadedMs:nav&&nav.domContentLoadedEventEnd>0?Math.round(nav.domContentLoadedEventEnd-nav.startTime):null,
    loadEventMs:nav&&nav.loadEventEnd>0?Math.round(nav.loadEventEnd-nav.startTime):pageLoadMs===null?null:Math.round(pageLoadMs)},
   hiddenMs:duration(hiddenTotalMs,hiddenSince,now),pausedMs:duration(pausedTotalMs,pausedSince,now),
   orientation:{initial:orientation.initial,current:orientation.current,changes:orientation.changes,counts:{...orientation.counts}},
   interruptions:{...interruptions},
   currentPhase:lastPhase,buffer,resizes,targets,
   targetActivity:{switches,uniqueTargets,largestTargetPixels},
   memory:{geometries:renderer.info.memory.geometries,textures:renderer.info.memory.textures},
   bounds:{blockMinimumMs:1000,stateBuckets:stateNames.length,intervalWindow:recent.length,intervalResolutionMs:intervalStepMs,intervalCapMs:intervalLimitMs}
  }
 }
 function checkpoint(state,force=false){
  if(!force&&state===lastState)return
  lastState=state
  const data={state,losses,restores,buffer,resizes,targets,at:Date.now()}
  if(debug)data.summary=summarySnapshot(performance.now())
  try{sessionStorage.setItem(key,JSON.stringify(data))}catch{}
 }
 if(debug&&!loadComplete)window.addEventListener('load',()=>{loadComplete=true;loadAt=performance.now()},{once:true})
 if(debug){
  const render=renderer.render,bind=renderer.setRenderTarget
  renderer.render=function(...args){
   if(this.getRenderTarget())offscreen++
   const result=render.apply(this,args)
   calls+=this.info.render.calls
   passes++
   return result
  }
  renderer.setRenderTarget=function(target,...rest){
   // A resize, a different render target and a repeated bind are
   // different events. Track identities without retaining textures.
   const prior=this.getRenderTarget()
   const result=bind.call(this,target,...rest)
   const bound=this.getRenderTarget()
   if(prior!==bound){switches++;frameSwitches++}
   if(bound){
    const size=dimensions.get(bound)
    if(!size){uniqueTargets++;dimensions.set(bound,{w:bound.width,h:bound.height})}
    else if(size.w!==bound.width||size.h!==bound.height){
     targets++;size.w=bound.width;size.h=bound.height
    }
    largestTargetPixels=Math.max(largestTargetPixels,bound.width*bound.height)
   }
   return result
  }
 }
 function measure(now,state){
  const size=canvas.width+'x'+canvas.height
  if(buffer&&buffer!==size)resizes++
  buffer=size
  const current=sceneName||state
  if(debug){
   const phase=classify(state),drawState=lastCycleState||phase
   if(drawState!==phase)resetActiveBaseline()
   const framePasses=passes,frameCalls=calls,memory=renderer.info.memory
   passes=calls=0
   const bucket=stateStats[drawState]||stateStats.other
   bucket.callbacks++;runStats.callbacks++
   bucket.offscreenPasses+=offscreen;runStats.offscreenPasses+=offscreen
   bucket.peakTargetSwitches=Math.max(bucket.peakTargetSwitches,frameSwitches)
   runStats.peakTargetSwitches=Math.max(runStats.peakTargetSwitches,frameSwitches)
   frameSwitches=offscreen=0
   if(framePasses>bucket.peakPasses)bucket.peakPasses=framePasses
   if(frameCalls>bucket.peakDrawCalls)bucket.peakDrawCalls=frameCalls
   if(memory.geometries>bucket.peakGeometries)bucket.peakGeometries=memory.geometries
   if(memory.textures>bucket.peakTextures)bucket.peakTextures=memory.textures
   if(framePasses>runStats.peakPasses)runStats.peakPasses=framePasses
   if(frameCalls>runStats.peakDrawCalls)runStats.peakDrawCalls=frameCalls
   if(memory.geometries>runStats.peakGeometries)runStats.peakGeometries=memory.geometries
   if(memory.textures>runStats.peakTextures)runStats.peakTextures=memory.textures
   const active=drawState==='flight'||drawState==='cabin'||drawState==='expedition'||drawState==='panel'
   if(framePasses){
    bucket.activeCount++
    if(active)runStats.activeCount++
    if(lastDrawAt&&lastDrawState===drawState&&now>lastDrawAt){
     const dt=now-lastDrawAt
     addInterval(bucket,dt)
     if(active){
      addInterval(runStats,dt)
      blockIntervals++;blockMs+=dt
      if(blockMs>=1000){
       const fps=blockIntervals*1000/blockMs
       recordBlock(bucket,fps);recordBlock(runStats,fps)
       blockMs=blockIntervals=0
      }
     }
     recent[recentNext]=Math.round(dt*10)/10
     recentNext=(recentNext+1)%recent.length
     if(recentCount<recent.length)recentCount++
    }
    if(drawState===phase&&now>resumeAfter&&!document.hidden&&!paused){lastDrawAt=now;lastDrawState=drawState}
    sample.passes=framePasses;sample.calls=frameCalls
    sample.geometries=memory.geometries;sample.textures=memory.textures
   }else{
    bucket.idleCallbacks++;runStats.idleCallbacks++
    resetActiveBaseline()
   }
   if(current!==lastState){recentCount=0;recentNext=0}
   lastPhase=phase;lastCycleState=phase
  }
  checkpoint(current)
 }
 function recentIntervals(){
  const out=new Array(recentCount),start=recentCount===recent.length?recentNext:0
  for(let i=0;i<recentCount;i++)out[i]=recent[(start+i)%recent.length]
  return out
 }
 if(debug)window.explorerStats=()=>({previous,state:lastState,losses,restores,buffer,resizes,targets,
  ...sample,intervals:recentIntervals(),summary:summarySnapshot(performance.now())})
 canvas.addEventListener('webglcontextlost',event=>{
  event.preventDefault()
  paused=true;losses++;reset();host.inert=true;notice.hidden=false
  if(debug){interruptions.contextLost++;if(pausedSince===null)pausedSince=performance.now();interruptFrames()}
  checkpoint('context lost / '+lastState,true)
  // Clear scene listeners and release Three.js objects while the old GL
  // context is still lost. Its handles are invalid in the restored context.
  // Keep the scene name so recovery can reopen the last committed phase.
  if(scene){
   scene.dispose()
   scene=null
   renderer.renderLists.dispose()
   host.replaceChildren()
  }
 })
 canvas.addEventListener('webglcontextrestored',()=>{
  // Three.js recreates its GL state first. Rebuild disposable local scenes
  // from the last committed inventory, without reloading the document.
  const restore=sceneName
  restores++;paused=false;host.inert=false
  if(debug){interruptions.contextRestored++;if(pausedSince!==null){pausedTotalMs+=performance.now()-pausedSince;pausedSince=null}interruptFrames()}
  api.recover()
  if(restore)enter(restore)
  notice.hidden=true
  checkpoint('restored',true)
  tell('Graphics restored · Reduced resolution')
 })
 window.addEventListener('pagehide',()=>{
  reset()
  if(debug){interruptions.pagehide++;interruptFrames();checkpoint('pagehide / '+lastState,true)}
 })
 window.addEventListener('pageshow',()=>{
  if(debug){interruptions.pageshow++;interruptFrames()}
 })
 window.addEventListener('blur',()=>{
  reset()
  if(debug){interruptions.blur++;interruptFrames()}
 })
 window.addEventListener('focus',()=>{
  if(debug){interruptions.focus++;interruptFrames()}
 })
 window.addEventListener('resize',()=>{
  // A viewport change releases input but keeps the route and planned flight.
  reset(true)
  if(debug){interruptions.resize++;noteOrientation();interruptFrames()}
 })
 if(debug)window.addEventListener('orientationchange',()=>{
  interruptions.orientationEvent++;noteOrientation();interruptFrames()
 })
 document.addEventListener('visibilitychange',()=>{
  reset()
  if(debug){
   const now=performance.now();interruptFrames()
   if(document.hidden){interruptions.hidden++;if(hiddenSince===null)hiddenSince=now}
   else{interruptions.visible++;if(hiddenSince!==null){hiddenTotalMs+=now-hiddenSince;hiddenSince=null}}
  }
  if(document.hidden)checkpoint('background / '+lastState,true)
 })
 return {
  land, resume:()=>enter('mars'),
  get active(){return !!scene},get paused(){return paused},
  measure,frame(dt){scene.frame(Math.min(.08,dt))}
 }
}
