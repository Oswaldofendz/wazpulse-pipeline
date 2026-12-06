import{store}from'./store.js';import{spanishEditorialReady,newsSpanish,isSpanishNews}from'./headline-language.js';import{translateFastHeadline,fastEditorial,validTranslation}from'./fast-editorial.js';
import{digest}from'./domain.js';
export async function prepareSpanishStory(env,story,{fetcher=fetch,now=Date.now,persist=true,reviewedHeadline=null}={}){
 if(!story.editorial)return{state:'ready',story};
 const db=store(env.DB),prior=typeof story.editorial==='string'?JSON.parse(story.editorial):story.editorial;
 const direct=['source-brief-es','rss-es'].includes(prior.provider)&&!isSpanishNews(story.title)&&!prior.contextPolicy,ready=spanishEditorialReady(story)&&(!direct||Boolean(validTranslation(story.title,prior.headline))),normalized={...prior,...Object.fromEntries(['headline','tweet','instagram'].filter(k=>prior[k]).map(k=>[k,newsSpanish(story.title,prior[k])]))};
 const reviewed=reviewedHeadline&&validTranslation(story.title,reviewedHeadline);if(reviewedHeadline&&!reviewed)return{state:'waiting',reason:'invalid-reviewed-translation'};
 if(!reviewedHeadline&&ready&&JSON.stringify(normalized)===JSON.stringify(prior))return{state:'ready',story};
 // Published/approved editions remain immutable. A revision requires review.
 const protectedJob=persist&&await db.first("SELECT 1 FROM channel_jobs WHERE story_id=? AND (state='approved' OR approved_at IS NOT NULL) LIMIT 1",story.id);if(protectedJob)return{state:'waiting',reason:'approved-language-edition',until:now()+900000};
 const text=reviewed|| (ready?normalized.headline:await translateFastHeadline(env,db,prior.contextEvidence||story.title,now(),{fetcher}));
 if(!text)return{state:'waiting',reason:'translation-pending',until:now()+300000};
 const editorial=ready&&!reviewed?normalized:{...fastEditorial(text,story.source),provider:reviewed?'owner-reviewed-es':'source-brief-es',strength:null,headlineLanguage:'es',translationState:'complete'};
 if(!persist)return{state:'ready',story:{...story,editorial:JSON.stringify(editorial)},editorial};
 const changed=await db.run("UPDATE stories SET editorial=? WHERE id=? AND editorial=? AND NOT EXISTS(SELECT 1 FROM channel_jobs WHERE story_id=stories.id AND (state='approved' OR approved_at IS NOT NULL))",JSON.stringify(editorial),story.id,typeof story.editorial==='string'?story.editorial:JSON.stringify(prior));
 if(!changed.meta?.changes)return{state:'waiting',reason:'language-edition-changed',until:now()+60000};
 if(reviewed)await db.set('translation:v2:'+(await digest(story.title)).slice(0,32),{text:reviewed,provider:'reviewed',model:'editorial-correction',at:now()});
 return{state:'ready',story:{...story,editorial:JSON.stringify(editorial)},editorial};
}
