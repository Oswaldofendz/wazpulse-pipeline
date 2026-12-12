// Measurements from the actual render, not an estimate of audience retention.
export function videoProductionReport(plan,result,spoken){
 const rounded=n=>Math.round(n*100)/100,finite=n=>Number.isFinite(n)&&n>=0;
 const report={version:'render-measurements-v1',duration:rounded(result.duration),width:result.width,height:result.height,fps:result.fps,audioCodec:result.audioCodec||null,sourceFrames:result.originalFrames,voice:plan.voice||null,words:spoken?.script?.words||null,resourceShots:plan.scenes.filter(s=>s.resourceKey).length,shots:plan.scenes.length};
 if(finite(result.renderedFrames))report.outputFrames=result.renderedFrames;
 if(finite(result.footageSeconds)&&finite(result.graphicSeconds)){report.footageSeconds=rounded(result.footageSeconds);report.graphicSeconds=rounded(result.graphicSeconds);report.footageRatio=rounded(result.footageSeconds/Math.max(.01,result.footageSeconds+result.graphicSeconds));}
 if(spoken?.script?.provider)report.scriptProvider=spoken.script.provider;
 report.observations=[];if(report.footageRatio<.5)report.observations.push('graphics-majority');if(plan.scenes.some(s=>!s.resourceKey&&s.renderMode!=='data-card'))report.observations.push('includes-generated-scenes');
 if(plan.qualityMetrics){const words=spoken?.timing?.words||[],end=spoken?.timing?.speechEnd||0,relevant=plan.scenes.map(s=>s.visualRelevance?.score).filter(Number.isFinite),keys=plan.scenes.map(s=>s.resourceKey).filter(Boolean);report.actualVoice=spoken?.speaker||plan.voice;report.scriptMode=spoken?.script?.structuredMode||null;report.wordsPerBeat=spoken?.script?.beats?.map(b=>b.voice.trim().split(/\s+/).length)||[];report.pauseCount=words.slice(1).filter((w,i)=>w.start-words[i].end>.12).length;report.alignmentSpeechOccupancy=end?rounded(words.reduce((n,w)=>n+w.end-w.start,0)/end):null;report.graphicScenes=plan.scenes.filter(s=>s.renderMode==='data-card').length;report.repeatedClipKeys=keys.length-new Set(keys).size;report.meanRelevance=relevant.length?rounded(relevant.reduce((n,v)=>n+v,0)/relevant.length):null;report.relevanceMethod='curated-phrase-tags-v1';report.audio=result.audioMetrics||null;report.reservations=plan.observedReservations||null;}
 return report;
}
