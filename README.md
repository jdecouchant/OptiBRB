To install the salticidae library, follow these steps - at least if you are running the project from an Apple Silicon:
1. cd salticidae
2. export CPATH="/opt/homebrew/include"
3. export LIBRARY_PATH="/opt/homebrew/lib"
4. cmake .
5. make
6. make install (you might need to sudo this command)
