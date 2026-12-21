import {DatabaseSync} from 'node:sqlite';

/// Stream a trusted, local snapshot under a single read transaction.
export async function copySnapshot(path,send) {
  const db=new DatabaseSync(path,{readOnly:true});
  try{
 db.exec("BEGIN");
 const schema=db.prepare("SELECT name,sql,type FROM sqlite_schema WHERE sql IS NOT NULL AND name NOT LIKE 'sqlite_%' ORDER BY rowid").all();
 for(const {name,sql,type} of schema){
  await send({seed:sql,rows:[[]]});
  if(type!=='table')continue;
  if(!/^\w+$/.test(name))throw Error('Table');
  const query=db.prepare("SELECT * FROM "+name);
  query.setReturnArrays(true);
  const seed="INSERT INTO "+name+" VALUES("+query.columns().map(()=>'?')+")";
  let rows=[],size=0;
  for(const row of query.iterate()){
   rows.push(row);size+=JSON.stringify(row).length;
   if(rows.length>=4000||size>1500000){await send({seed,rows});rows=[];size=0}
  }
  if(rows.length)await send({seed,rows});
 }

  }finally{db.close()}
}
