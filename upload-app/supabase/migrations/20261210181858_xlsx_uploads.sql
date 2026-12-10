begin;

alter table public.file_uploads
  drop constraint file_uploads_file_type_check,
  add constraint file_uploads_file_type_check
    check (file_type in ('csv', 'json', 'txt', 'xlsx'));

update storage.buckets
   set allowed_mime_types = array_append(
     allowed_mime_types, 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet'
   )
 where id = 'raw-uploads'
   and not ('application/vnd.openxmlformats-officedocument.spreadsheetml.sheet' = any(allowed_mime_types));

commit;
