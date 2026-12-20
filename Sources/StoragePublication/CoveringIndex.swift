import Foundation

extension PublicationStorage {
    public static func coveringIndex(prefix: String, total: Int, terms: Int) -> (definition: String, populate: String, validate: String) {
        let table = prefix + "storagekit_relation_101_cover"
        let definition = """
        CREATE TABLE \(table)(scope TEXT NOT NULL,block INTEGER NOT NULL,records BLOB NOT NULL,
        children BLOB NOT NULL,PRIMARY KEY(scope,block),
        CHECK(length(records)+length(children)<1900000)) STRICT, WITHOUT ROWID
        """
        let populate = """
        INSERT INTO \(table)
        SELECT s.name,p.c0/256,
        jsonb_group_array(jsonb_array(p.c0,p.c1,p.c2,p.c3,p.c4,p.c5,p.c6) ORDER BY p.c0),
        jsonb_group_array(jsonb_object(
        '102',(SELECT jsonb_group_array(jsonb_array(d.c2,d.c3) ORDER BY d.c1)
        FROM \(prefix)storagekit_relation_102 d WHERE d.scope=p.scope AND d.c0=p.c0),
        '103',(SELECT ','||group_concat(hex(d.c2),',' ORDER BY d.c1)||','
        FROM \(prefix)storagekit_relation_103 d WHERE d.scope=p.scope AND d.c0=p.c0)) ORDER BY p.c0)
        FROM \(prefix)storagekit_relation_101 p JOIN \(prefix)storagekit_scopes s ON p.scope=s.id
        GROUP BY p.scope,p.c0/256
        """
        let validate = """
        SELECT 1 AS ok WHERE (SELECT count(*) FROM \(prefix)storagekit_scopes)=1
        AND (SELECT count(*)=\(total) AND min(c0)=0 AND max(c0)=\(total-1) FROM \(prefix)storagekit_relation_101)
        AND (SELECT count(*) FROM \(prefix)storagekit_relation_103)=\(terms)
        AND NOT EXISTS (SELECT 1 FROM \(prefix)storagekit_relation_102 WHERE c1<0 OR c1>=128)
        AND (SELECT sum(json_array_length(records))=\(total) AND sum(json_array_length(children))=\(total)
         AND count(*)=\((total+255)/256) FROM \(table))
        """
        return (definition, populate, validate)
    }

}
