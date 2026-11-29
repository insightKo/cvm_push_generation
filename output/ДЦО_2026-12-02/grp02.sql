\pset format unaligned
\pset fieldsep '\t'
\pset footer off
select id, name, node_type, parent from cvm.cvm_category where node_type = 1 order by id;
