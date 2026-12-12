// Measurements from the actual render, not an estimate of audience retention.
export function videoProductionReport(plan,result,spoken){
 const rounded=n=>Math.round(n*100)/100,finite=n=>Number.isFinite(n)&&n>=0;
 const report={version:'render-measurements-v1',duration:rounded(result.duration),width:result.width,height:result.height,fps:result.fps,audioCodec:result.audioCodec||null,sourceFrames:result.originalFrames,voice:plan.voice||null,words:spoken?.script?.words||null,resourceShots:plan.scenes.filter(s=>s.resourceKey).length,shots:plan.scenes.length};
 if(finite(result.renderedFrames))report.outputFrames=result.renderedFrames;
 if(finite(result.footageSeconds)&&finite(result.graphicSeconds)){report.footageSeconds=rounded(result.footageSeconds);report.graphicSeconds=rounded(result.graphicSeconds);report.footageRatio=rounded(result.footageSeconds/Math.max(.01,result.footageSeconds+result.graphicSeconds));}
 if(spoken?.script?.provider)report.scriptProvider=spoken.script.provider;
 report.observations=[];if(report.footageRatio<.5)report.observations.push('graphics-majority');if(report.resourceShots<report.shots)report.observations.push('includes-generated-scenes');
 return report;
}
