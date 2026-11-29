import{WAN_SPACE,WAN_BACKUP_SPACE,HF_SPACE,HF_ZSPACE}from'./hf-endpoints.js';
import{spaceConnection}from'./hf-transport.js';
import{SPEECH_SPACE,CPU_SPEECH_SPACE}from'./hf-speech.js';
export async function withHfConnection(env,run,serviceOrigin=WAN_SPACE){
 if(![WAN_SPACE,WAN_BACKUP_SPACE,HF_SPACE,HF_ZSPACE,SPEECH_SPACE,CPU_SPEECH_SPACE].includes(serviceOrigin))throw Error('hf-connection-host');
 const{connect}=await import('cloudflare:sockets');
 const socket=connect({hostname:new URL(serviceOrigin).hostname,port:443},{secureTransport:'on'});
 const connection=spaceConnection(socket,serviceOrigin);
 try{await socket.opened;return await run(connection.fetcher);}finally{await connection.close();}
}
