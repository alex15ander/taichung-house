// Public-only household aggregate feed. No credentials. Fails closed to bundled snapshot.
(function(){
'use strict';
const sheetId='1Rz3FfQ2l2C0G9LT-VaM-WVZ2TjgTaiMnR8ehdhOQD-M';
const counties=['全台','臺北市','新北市','桃園市','臺中市','臺南市','高雄市','宜蘭縣','新竹縣','苗栗縣','彰化縣','南投縣','雲林縣','嘉義縣','屏東縣','臺東縣','花蓮縣','澎湖縣','基隆市','新竹市','嘉義市','金門縣','連江縣'];
const district=['中區','東區','南區','西區','北區','西屯區','南屯區','北屯區','豐原區','東勢區','大甲區','清水區','沙鹿區','梧棲區','后里區','神岡區','潭子區','大雅區','新社區','石岡區','外埔區','大安區','烏日區','大肚區','龍井區','霧峰區','太平區','大里區','和平區'];
const ages=Array.from({length:20},(_,i)=>(i*5)+'-'+(i*5+4)).concat('100+');
const month=s=>typeof s==='string'&&/^\d{3}\/(0[1-9]|1[0-2])$/.test(s);
const number=s=>{const [y,m]=s.split('/').map(Number);return y*100+m;};
function iso(p){const [y,m]=p.split('/').map(Number);return (y+1911)+'-'+String(m).padStart(2,'0')+'-01';}
function validate(d,floor='115/10'){
 if(!d||Object.keys(d).some(k=>!['latest_period','csv'].includes(k))||!month(d.latest_period)||number(d.latest_period)<number(floor)||iso(d.latest_period)>new Date(Date.now()+8*3600000).toISOString().slice(0,10)||typeof d.csv!=='string'||d.csv.length>10000000)throw Error('metadata');
 const [head,...lines]=d.csv.trim().replace(/^\ufeff/,'').split(/\r?\n/);
 if(head!=='年月,縣市,區,性別,年齡組,人數')throw Error('header');
 const data=new Map(), periods=new Set(), totals=new Map();
 for(const line of lines){
  const fields=line.split(',');
  if(fields.length!==6)throw Error('column');
  const [period,county,area,sex,age,count]=fields;
  if(!month(period)||!counties.includes(county)||!(area==='全區'||county==='臺中市'&&district.includes(area))||!['男','女'].includes(sex)||!ages.includes(age)||!/^\d{1,10}$/.test(count)||!Number.isSafeInteger(+count))throw Error('row');
  const key=[period,county,area,sex,age].join('|');
  if(data.has(key))throw Error('duplicate');
  data.set(key,+count);periods.add(period);
  const k=[period,county,area].join('|');totals.set(k,(totals.get(k)||0)+ +count);
 }
 const [endYear]=d.latest_period.split('/').map(Number);
 const expected=Array.from({length:endYear-107},(_,i)=>(107+i)+'/12').concat(d.latest_period);
 if(periods.size!==expected.length||expected.some(p=>!periods.has(p))||lines.length!==expected.length*52*42)throw Error('scope');
 for(const p of expected)for(const sex of ['男','女'])for(const age of ages){
  const get=(c,a)=>{const v=data.get([p,c,a,sex,age].join('|'));if(v===undefined)throw Error('missing age');return v;};
  if(get('全台','全區')!==counties.slice(1).reduce((n,c)=>n+get(c,'全區'),0)||get('臺中市','全區')!==district.reduce((n,a)=>n+get('臺中市',a),0))throw Error('mismatch');
 }
 return {data:d,count:lines.length,totals};
}
async function decode(csv,floor){
 const cells=csv.trim().split(/\r?\n/).map(line=>{const s=line.startsWith('"')&&line.endsWith('"')?line.slice(1,-1):line;if(!/^[A-Za-z0-9_:+/=.\-]+$/.test(s))throw Error('cell');return s;});
 const [first,...rows]=cells,h=first.split(':');
 if(h.length!==7||h[0]!=='ecard-v1'||h[1]!=='housepop'||!/^\d{4}-\d{2}-01$/.test(h[2])||!/^[0-9a-f]{64}$/.test(h[3])||!h.slice(4).every(s=>/^[1-9][0-9]*$/.test(s))||rows.length!==+h[4]||rows.length>2000||+h[5]>20000000)throw Error('manifest');
 const b64=rows.map((r,i)=>{const prefix=String(i+1).padStart(4,'0')+':';if(!r.startsWith(prefix)||r.length>20005)throw Error('chunk');return r.slice(prefix.length);}).join('');
 const bytes=Uint8Array.from(atob(b64),c=>c.charCodeAt(0));if(bytes.length!==+h[5])throw Error('length');
 const hash=Array.from(new Uint8Array(await crypto.subtle.digest('SHA-256',bytes)),x=>x.toString(16).padStart(2,'0')).join('');
 if(hash!==h[3])throw Error('digest');
 const v=validate(JSON.parse(new TextDecoder('utf-8',{fatal:true}).decode(bytes)),floor);
 if(iso(v.data.latest_period)!==h[2]||v.count!==+h[6])throw Error('manifest mismatch');
 return v;
}
async function loadPopulationData(fallbackCsv,floor='115/10'){
 const fallback=validate({latest_period:floor,csv:fallbackCsv},floor);
 const controller=new AbortController(),timeout=setTimeout(()=>controller.abort(),6000);
 try{
  const url='https://docs.google.com/spreadsheets/d/'+sheetId+'/gviz/tq?tqx=out:csv&headers=0&sheet='+encodeURIComponent('週更_housepop')+'&t='+Date.now();
  const response=await fetch(url,{cache:'no-store',credentials:'omit',signal:controller.signal});
  if(!response.ok)throw Error('HTTP');
  const v=await decode(await response.text(),floor);
  return {...v,live:true};
 }catch{return {...fallback,live:false};}finally{clearTimeout(timeout);}
}
window.HousePopulationWeekly={validate,decode,loadPopulationData};
})();
