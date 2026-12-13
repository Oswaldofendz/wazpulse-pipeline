export function closeSchema(schema){
 const next=structuredClone(schema);
 const visit=value=>{if(!value||typeof value!=='object')return;if(value.type==='object'&&value.properties){value.additionalProperties=false;value.required=Object.keys(value.properties);}for(const child of Object.values(value))if(Array.isArray(child))child.forEach(visit);else visit(child);};visit(next);return next;
}
export function groqPayload(args,{structured=false,strict=false}={}){
 const schema=args.response_format.json_schema,messages=args.messages.map(m=>({...m}));
 if(!strict){const rule='Devuelve únicamente el objeto JSON de este esquema: '+JSON.stringify(schema);if(structured)messages[0].content+='\n'+rule;else messages.push({role:'user',content:rule});}
 return{model:'openai/gpt-oss-120b',messages,response_format:strict?{type:'json_schema',json_schema:{name:'wacapital_editorial',strict:true,schema:closeSchema(schema)}}:{type:'json_object'},reasoning_effort:'low',temperature:args.temperature,max_completion_tokens:2600};
}
