/// Only loaded inside a local workerd isolate. Never expose this entry point to a network.
import {DurableObject} from 'cloudflare:workers';

import {applyChanges} from '../../src/BoundWrites';

export class Meter extends DurableObject {
 async fetch(req){
  const sql=this.ctx.storage.sql, body=await req.json();
  let reads=0,writes=0;
  function execute(statement,args=[]){
   const cursor=sql.exec(statement,...args);
   const data=Array.from(cursor.raw());
   reads+=cursor.rowsRead;writes+=cursor.rowsWritten;
   return data;
  }
  if (body.seed){
    this.ctx.storage.transactionSync(()=>{for(const args of body.rows) execute(body.seed,args)});
    return new Response();
  }
  const receipts=[];
  const rollback=new Error("qualification");

  try {
    this.ctx.storage.transactionSync(()=>{
      if(!body.preview){
        const {statements,target}=body.steps[0];
        const current=execute(statements[0].sql);
        if(JSON.stringify(current)===JSON.stringify([[target.revision,target.size,target.receipt]]))return;
      }
      for(const change of body.steps){
        const before=[reads,writes];
        applyChanges({exec:(statement,...args)=>execute(statement,args)},change.statements);
        receipts.push({reads:reads-before[0],writes:writes-before[1]});
      }
      if(body.preview) throw rollback;
    });
  } catch(error) { if(error!==rollback) throw error; }
  return Response.json(receipts);
 }
}
export default {fetch(req,env){return env.LOCAL.getByName("qualification").fetch(req)}};
