revoke all on database "${configurationDatabase}" from "${invitationReaderLogin}";
grant connect on database "${configurationDatabase}" to "${invitationReaderLogin}";

revoke all on schema public from "${invitationReaderLogin}";
grant usage on schema public to "${invitationReaderLogin}";
revoke all on all tables in schema public from "${invitationReaderLogin}";
revoke all on all sequences in schema public from "${invitationReaderLogin}";

grant select on invitations to "${invitationReaderLogin}";
