export const VIDEO_EXPERIMENT_FLAGS=['VIDEO_SCRIPT_GUARDS_ENABLED','VIDEO_STATIC_FOOTAGE_ENABLED','VIDEO_SCRIPT_V13_ENABLED','GROQ_STRUCTURED_OUTPUT_ENABLED','VIDEO_VOICE_BALANCED_ENABLED','VIDEO_RELEVANT_FOOTAGE_ENABLED','VIDEO_CLEAN_EDIT_ENABLED','VIDEO_AUDIO_POLISH_ENABLED','VIDEO_QUALITY_METRICS_ENABLED','VIDEO_SHORT_SHOTS_ENABLED','VIDEO_ORIGINAL_BED_ENABLED','VIDEO_LAB_ENABLED'];
// One text binding instead of ten: Workers Free limits secrets + variables.
export function withVideoExperiments(env){
 let options;try{options=JSON.parse(env.VIDEO_EXPERIMENTS||'{}');}catch{return env;}
 if(!options||typeof options!=='object'||Array.isArray(options))return env;
 return{...env,...Object.fromEntries(VIDEO_EXPERIMENT_FLAGS.filter(k=>[true,false,'true','false'].includes(options[k])).map(k=>[k,String(options[k])]))};
}
