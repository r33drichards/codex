// Exhaustively enumerate the Fenced config of CodexTurns.tla.
// Dense integer state encoding; no symmetry reduction or sampling.
// This mirrors the TLA+ transitions; it does not execute the TLA+ file.
"use strict";
function explore(workers, deliveries, maxEpoch, limit=Infinity) {
  const radix = 1 + 2 * deliveries * (maxEpoch + 1);
  const weight = Array.from({length: workers}, (_, w)=>radix**w);
  const effectWeight=Array.from({length:deliveries},(_,d)=>3**d);
  const leaseW=radix**workers, epochW=leaseW*(workers+1), pendingW=epochW*(maxEpoch+1);
  const effectW=pendingW*2**deliveries, stopW=effectW*3**deliveries;
  if (!Number.isSafeInteger(stopW * (deliveries + 1))) {
    throw new RangeError("configuration cannot be encoded in safe integers");
  }
  const init=(2**deliveries-1)*pendingW;
  const seen=new Set([init]), q=[init];
  let edges=0, maxDepth=0, frontier=1;
  for(let i=0;i<q.length;i++){
    if(i===frontier){frontier=q.length;++maxDepth;}
    const s=q[i];
    const lease=(Math.floor(s/leaseW)%(workers+1))-1;
    const epoch=Math.floor(s/epochW)%(maxEpoch+1);
    const pending=Math.floor(s/pendingW)%2**deliveries;
    const effects=Math.floor(s/effectW)%3**deliveries;
    const stop=Math.floor(s/stopW)-1;
    let ownerCount=0, ownerDelivery=-1;
    function add(next) {
      ++edges;
      if(!seen.has(next)){seen.add(next);q.push(next);}
    }
    for(let w=0;w<workers;++w){
      const local=Math.floor(s/weight[w])%radix;
      const owner=local>0 && w===lease && Math.floor((local-1)/(2*deliveries))===epoch;
      if(owner)++ownerCount;
      if(local===0){
        if(w===lease||epoch===maxEpoch)continue;
        for(let d=0;d<deliveries;++d){
          if((pending&(1<<d))===0 || d===stop)continue;
          add(s+(w-lease)*leaseW+epochW+(1+2*((epoch+1)*deliveries+d))*weight[w]);
        }
      }else{
        const d=Math.floor((local-1)/2)%deliveries, issued=(local-1)%2===1;
        if(owner)ownerDelivery=d;
        const release=w===lease?(lease+1)*leaseW:0;
        const cleared=s-local*weight[w]-release;
        add(cleared); // crash
        if(owner&&(pending&(1<<d)))add(cleared-(1<<d)*pendingW); // finish
        if(owner&&!issued&&d!==stop&&Math.floor(effects/effectWeight[d])%3<2)
          add(s+weight[w]+effectWeight[d]*effectW);
      }
    }
    if(ownerCount>1)throw Error("multiple authorized owners");
    if(lease!==-1&&ownerCount!==1)throw Error("lease points at no current owner");
    if(ownerCount===1&&stop===-1){
      for(let receiver=0;receiver<workers;++receiver){
        add(s+(ownerDelivery+1)*stopW); // shared stop independent of recipient
      }
    }
    if(seen.size>=limit)return {complete:false,states:seen.size,edges,maxDepth};
  }
  return {complete:true,states:seen.size,edges,maxDepth};
}
for (const config of [[2,2,3], [3,3,5]]) {
  const result = explore(...config);
  console.log(JSON.stringify({workers:config[0], deliveries:config[1], generations:config[2], ...result}));
  const expected = config[0] === 2 ? 2480 : 1553868;
  if (!result.complete || result.states !== expected) throw new Error("unexpected state count");
}
