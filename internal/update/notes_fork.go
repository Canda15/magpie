package update

// The fork's releases live at Site, but its release notes do not: the fork
// writes none of its own, and the versions after the one an xmod build sits on
// are upstream's releases. Point the notes feed back at upstream's site, so
// What's new keeps reading the notes it names. MAGPIE_NOTES_FEED still wins.
func init() {
	notesFeed = upstream + "/api/notes"
}
