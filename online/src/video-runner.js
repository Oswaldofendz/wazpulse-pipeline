// A Worker must not retain decoded clips / rendered output and then load the
// same MP4 again for upload in one invocation. Drain a saved delivery first;
// otherwise do one motion stage and leave its delivery to the next turn.
export async function runVideoStages(motion,videos){
 const video=await videos.step();
 if(!['idle','disabled','busy'].includes(video.state))return{motion:{state:'deferred-for-delivery'},video};
 return{motion:await motion.step(),video};
}
