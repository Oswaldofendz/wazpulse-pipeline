const small=['cero','uno','dos','tres','cuatro','cinco','seis','siete','ocho','nueve','diez','once','doce','trece','catorce','quince','dieciséis','diecisiete','dieciocho','diecinueve','veinte','veintiuno','veintidós','veintitrés','veinticuatro','veinticinco','veintiséis','veintisiete','veintiocho','veintinueve'];
const tens=['','','','treinta','cuarenta','cincuenta','sesenta','setenta','ochenta','noventa'],hundreds=['','ciento','doscientos','trescientos','cuatrocientos','quinientos','seiscientos','setecientos','ochocientos','novecientos'];
const apocope=s=>s.replace(/veintiuno$/,'veintiún').replace(/uno$/,'un');
function integer(n){
 if(n<30)return small[n];if(n<100)return tens[Math.floor(n/10)]+(n%10?' y '+small[n%10]:'');if(n===100)return'cien';if(n<1000)return hundreds[Math.floor(n/100)]+(n%100?' '+integer(n%100):'');
 if(n<1000000)return(Math.floor(n/1000)===1?'mil':apocope(integer(Math.floor(n/1000)))+' mil')+(n%1000?' '+integer(n%1000):'');
 return(Math.floor(n/1000000)===1?'un millón':apocope(integer(Math.floor(n/1000000)))+' millones')+(n%1000000?' '+integer(n%1000000):'');
}
// Used only to compare captions with spoken ASR words. Captions keep their
// original figures and each expanded word stays inside its measured time span.
export function spokenTokens(text){
 const core=String(text).replace(/^[¿¡("'“]+|[.,;:!?"'”)]+$/gu,''),m=/^([$€£]?)([+-]?\d+(?:[.,]\d+)*)(%)?$/u.exec(core);if(!m)return[String(text)];
 let number=m[2],sign='';if(/^[+-]/.test(number)){sign=number[0]==='-'?'menos ':'más ';number=number.slice(1);}
 let whole=number,fraction='';const last=Math.max(number.lastIndexOf('.'),number.lastIndexOf(','));
 if(last>=0){if(/^[1-9]\d{0,2}(?:[.,]\d{3})+$/.test(number))whole=number.replace(/[.,]/g,'');else{if((number.match(/[.,]/g)||[]).length>1&&(!number.includes('.')||!number.includes(',')))return[String(text)];whole=number.slice(0,last).replace(/[.,]/g,'');fraction=number.slice(last+1);}}
 const n=Number(whole);if(!Number.isSafeInteger(n)||n>999999999999||fraction.length>8)return[String(text)];
 const currency={'$':'dólares','€':'euros','£':'libras'}[m[1]],base=integer(n),value=currency?apocope(base):base;
 return(sign+value+(fraction?' punto '+[...fraction].map(d=>small[Number(d)]).join(' '):'')+(m[3]?' por ciento':'')+(currency?' '+currency:'')).split(' ');
}
