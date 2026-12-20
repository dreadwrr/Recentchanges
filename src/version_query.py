import sys


def get_vrn(flg):
    if flg in ("-v", "--version"):

        print("version 6.8.0.0 h&k enterprisez 12/20/2026")
        print
        print("recentchanges aka Developer buddy")
        print
        return 0

    elif "help" in flg or flg == "-h":
        print("version 6.8.0.0")
        print()
        print("recentchanges aka Developer buddy")
        print()
        print(
            "recentchanges. aka Developer buddy      recentchanges / recentchanges search\n"
            "Provide ease of pattern finding ie what files to block we can do this a number of ways\n"
            "1) if a file was there (many as in more than a few) and another search lists them as deleted its either a sys file or not but unwanted nontheless\n"
            "2) Is a system file inherent to the specifc platform\n"
            "3) intangibles ie trashed items that may pop up infrequently and are not known about\n"
        )
        print("Modes available")
        print()
        print()
        print("\t\t\toutput AppData")
        print()
        print("recentchanges\t\tsearch for files 5 minutes or newer")
        print("recentchanges s\t\twhere s is time in seconds")
        print()
        print()
        print("Modes")
        print()
        print("Search\t\t\toutput Desktop")
        print()
        print("recentchanges search\tsearch for files 5 minutes or newer")
        print("recentchanges search s\twhere s is time in seconds")
        print()
        print("Search for files newer than a file or directory")
        print()
        print("recentchanges search C:\\users\\user\\myfile.txt\t\t\tsearch for files newer than myfile")
        print("recentchanges search myfile.txt")
        print("recentchanges search 'C:\\My Directory\\with spaces\\'\t... newer than directory")
        print()
        print()
        print("Query")
        print()
        print("Find out information about files from searches.")
        print()
        print("Inverse the search")
        print()
        print("rnt.bat shortcut for recentchanges")
        print("rnt \t\t\tsearch for filtered rather than unfiltered files AppData")
        print("rnt search \t\tsearch for filtered rather than unfiltered files\t\t\t output Desktop")
        print("rnt search myfile.txt\tsearch for unfiltered rather than filtered files\t\t\t . ")
        print()
        print()
        print("If having problems with keys.")
        print("1. Try to delete the all .gpg to make new ones. 2. Failing that do the same as 1 but change email in config.toml to make a new keypair")
        print()
        print()
        print(
            "If having problem with gpg key\n"
            "delete the keys for user\n"
            "gpg --list-keys . grab the key fingerprint for the email in config.toml.\n"
            "as user gpg --delete-secret-keys <fingerprint>\n"
            "gpg --delete-keys <fingerprint>"
        )
        print()
        print("failing that use recentchanges reset to delete the key")
        return 0
    print("invalid flag", flg)
    return 1


if __name__ == "__main__":
    if len(sys.argv) > 1:
        sys.exit(get_vrn(sys.argv[1]))
