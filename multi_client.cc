#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <pthread.h>
#include <signal.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <cstdlib>
#include <iostream>
#include <string>

/*
 * ======================================================================
 *  사용자 중심 터미널 협업 채팅 프로그램 - 멀티스레드 클라이언트
 * ======================================================================
 *
 * [사용자 관점의 화면 설계]
 * 사용자가 글을 입력하는 동안에도 새 메시지를 놓치지 않도록 입력·송신은
 * 메인 스레드가, 수신은 별도 스레드가 담당한다. 일반 채팅, 귓속말,
 * 공지, 투표, 호출과 오류를 색상으로 구분하여 많은 내용이 도착해도
 * 메시지의 목적을 빠르게 파악할 수 있게 하였다.
 *
 * 명령어가 잘못되면 연결을 끊지 않고 올바른 사용법을 안내한다. 음소거,
 * 알림, 집중 모드와 선택 공개 메시지를 통해 사용자가 보고 싶은 정보와
 * 참여 방법을 직접 선택할 수 있도록 설계하였다.
 *
 * [기능별 화면 표현]
 * - 일반 채팅에는 작성 시각과 메시지 번호가 보여 답장·수정·보관 대상을
 *   번호로 쉽게 선택할 수 있다.
 * - 귓속말과 ASCII 스탬프는 자주색, 공지와 시스템 안내는 노란색,
 *   투표는 파란색, 질문·포인트·순위는 초록색으로 구분한다.
 * - @호출 메시지는 청록색과 터미널 알림음으로 즉시 알아차리게 한다.
 *   알림이 부담스러운 사용자는 /notify off로 끌 수 있다.
 * - 오류는 빨간색으로 표시하고 프로그램을 종료하지 않으므로 사용자가
 *   명령어를 고쳐 다시 시도할 수 있다.
 * - 기능이 많아진 점을 고려해 /menu에서 목적별 기능을 먼저 고르고,
 *   /menu 1~5로 필요한 명령어만 확인할 수 있게 하였다. /help는 전체
 *   명령어가 필요한 사용자를 위해 모든 분류를 한 번에 보여 준다.
 * - 질문은 미해결·해결 상태와 답변 수를 함께 표시하여 답변이 필요한
 *   질문을 쉽게 찾고, /question 번호로 관련 답변만 모아 볼 수 있다.
 * - 검색 결과와 협업 활동 요약은 각각 별도 색상과 구역으로 출력하여
 *   실시간 대화와 과거 조회 결과가 섞여 보이지 않게 하였다.
 * - 익명 질문은 화면 어디에서도 실제 닉네임을 표시하지 않지만 일반 질문과
 *   같은 Q# 번호를 사용해 답장·상세 보기·해결 절차를 그대로 이용한다.
 * - 접속 직후 환영 화면에는 일반 채팅 시작 방법과 /menu를 먼저 안내해
 *   명령어를 미리 외우지 않아도 바로 사용할 수 있도록 하였다.
 * - 터미널은 사용자가 입력한 글을 먼저 화면에 표시하므로 서버가 같은 글을
 *   정식 채팅 형식으로 돌려주면 두 번 보이는 문제가 있다. Enter 직후 입력
 *   줄만 지우고 서버가 보낸 시각·번호·닉네임 포함 메시지만 남겨 중복처럼
 *   보이지 않게 하였다. 실제 터미널에서만 적용해 파일 입력은 보존한다.
 * - 자신이 보낸 공개 글은 밝은 청록색과 고정 들여쓰기로 표시하고 상대방의
 *   글은 기존처럼 왼쪽에 표시한다. 화면 폭을 정확히 알기 어려운 터미널에서
 *   완전한 오른쪽 정렬은 긴 글을 깨뜨릴 수 있어 안정적인 들여쓰기를 선택했다.
 */

namespace {

constexpr std::size_t MAX_INPUT = 1500;
std::atomic<bool> running{true};

const char* RESET = "\033[0m";
const char* BOLD = "\033[1m";
const char* RED = "\033[31m";
const char* GREEN = "\033[32m";
const char* YELLOW = "\033[33m";
const char* BLUE = "\033[34m";
const char* MAGENTA = "\033[35m";
const char* CYAN = "\033[36m";
const char* BRIGHT_CYAN = "\033[96m";
const char* SELF_INDENT = "                        ";

bool starts_with(const std::string& value, const std::string& prefix) {
    return value.size() >= prefix.size() && value.compare(0, prefix.size(), prefix) == 0;
}

/*
 * [입력 줄 정리]
 * Enter를 누르면 커서는 방금 입력한 줄의 다음 줄로 내려간다. ANSI 명령으로
 * 한 줄 위로 이동한 뒤 그 줄을 지우면 잠시 후 서버가 돌려주는 정식 메시지만
 * 화면에 남는다. isatty 검사로 실제 대화형 터미널에서만 실행하므로 테스트의
 * 파이프 입력이나 파일 리다이렉션 결과에 불필요한 제어 문자가 섞이지 않는다.
 */
void erase_entered_line() {
    if (isatty(STDIN_FILENO) && isatty(STDOUT_FILENO))
        std::cout << "\033[1A\r\033[2K" << std::flush;
}

/* 긴 메시지도 일부만 전송되고 끝나지 않도록 남은 바이트를 모두 보낸다. */
bool send_all(int socket, const std::string& packet) {
    std::size_t total = 0;
    while (total < packet.size()) {
        const ssize_t sent = send(socket, packet.data() + total, packet.size() - total, 0);
        if (sent > 0) total += static_cast<std::size_t>(sent);
        else if (sent < 0 && errno == EINTR) continue;
        else return false;
    }
    return true;
}

/* 닉네임 등록 성공·실패 안내 한 줄을 먼저 받아 채팅 시작 가능 여부를 판단한다. */
bool registration_result(int socket, std::string& line) {
    line.clear();
    while (line.size() <= 4096) {
        char ch;
        const ssize_t received = recv(socket, &ch, 1, 0);
        if (received == 1) {
            if (ch == '\n') {
                if (!line.empty() && line.back() == '\r') line.pop_back();
                return true;
            }
            line.push_back(ch);
        } else if (received < 0 && errno == EINTR) continue;
        else return false;
    }
    return false;
}

/*
 * [접속 환영 화면]
 * 처음부터 긴 전체 도움말을 보여 주면 핵심 행동을 찾기 어렵다. 따라서
 * 닉네임, 일반 채팅 방법, 질문 목록, 기능 메뉴만 짧게 안내한다. ASCII 선을
 * 사용하여 한글 폭 계산이나 터미널 종류가 달라도 화면이 크게 깨지지 않는다.
 */
void welcome(const std::string& nickname) {
    std::cout << CYAN << BOLD
              << "\n===============================================================\n"
              << "                     ROBOT TEAM CHAT\n"
              << "===============================================================\n"
              << "  환영합니다, " << nickname << "님!\n"
              << "  일반 채팅 : 내용을 바로 입력하세요.\n"
              << "  질문 확인 : /questions       활동 요약 : /recap\n"
              << "  전체 도움 : /help            화면 정리 : /clear\n"
              << "===============================================================\n"
              << RESET << std::flush;
}

/*
 * [분야별 기능 메뉴]
 * /menu는 여섯 개의 목적만 먼저 보여 주고 /menu 번호는 해당 기능만 펼친다.
 * 사용자가 원하는 일을 기준으로 분류했으므로 긴 명령어 목록을 처음부터
 * 읽지 않아도 된다. /help에서 all을 전달하면 모든 분류를 연속으로 출력한다.
 */
void menu(const std::string& section) {
    if (section.empty()) {
        std::cout << CYAN << BOLD
                  << "\n======================= 기능 메뉴 =======================\n"
                  << "  1. 대화와 감정 표현       (/menu 1)\n"
                  << "  2. 질문·답변과 포인트     (/menu 2)\n"
                  << "  3. 공지와 투표            (/menu 3)\n"
                  << "  4. 집중과 개인 설정       (/menu 4)\n"
                  << "  5. 메시지 관리와 예약     (/menu 5)\n"
                  << "  6. 검색과 활동 요약       (/menu 6)\n"
                  << "  전체 명령어               (/help)\n"
                  << "=========================================================\n"
                  << RESET << std::flush;
        return;
    }
    const bool all = section == "all";
    if (!all && section != "1" && section != "2" && section != "3" &&
        section != "4" && section != "5" && section != "6") {
        std::cerr << RED << "[오류] 메뉴 번호는 1~6입니다. /menu를 확인하세요."
                  << RESET << std::endl;
        return;
    }
    std::cout << CYAN << BOLD << "\n======================= 명령어 안내 =======================\n";
    if (all || section == "1")
        std::cout << "[1. 대화와 감정 표현]\n"
                  << "  내용 바로 입력                  전체 채팅\n"
                  << "  @닉네임 내용                    사용자 호출\n"
                  << "  /w 닉네임 내용                  귓속말\n"
                  << "  /reply 번호 내용                특정 메시지 답장\n"
                  << "  /art list, /art 이름            로봇 ASCII 스탬프\n"
                  << "  /who                            접속자 목록\n";
    if (all || section == "2")
        std::cout << "[2. 질문·답변과 포인트]\n"
                  << "  /q 질문내용                     공식 질문 등록\n"
                  << "  /anonq 질문내용                 작성자를 숨긴 질문 등록\n"
                  << "  /questions                      미해결 질문 목록\n"
                  << "  /questions all                  전체 질문 목록\n"
                  << "  /question 질문번호              질문과 답변 모아보기\n"
                  << "  /reply 질문번호 답변            질문에 공식 답변\n"
                  << "  /praise 답변번호                좋은 답변 채택·칭찬\n"
                  << "  /points, /rank                  포인트·칭호·순위\n";
    if (all || section == "3")
        std::cout << "[3. 공지와 투표]\n"
                  << "  /notice 내용                    공동 공지 등록·교체\n"
                  << "  /notice                         현재 공지 확인\n"
                  << "  /notice clear|ack|status        삭제·읽음·확인 현황\n"
                  << "  /poll 질문 | 선택1 | 선택2      투표 생성\n"
                  << "  /vote 번호                      투표 참여\n"
                  << "  /poll result, /poll close       결과 확인·종료\n";
    if (all || section == "4")
        std::cout << "[4. 집중과 개인 설정]\n"
                  << "  /focus 분, /focus off           집중 모드 시작·종료\n"
                  << "  /catchup                        집중 중 놓친 메시지\n"
                  << "  /mute 닉네임, /unmute 닉네임   음소거·해제\n"
                  << "  /mute list                      음소거 목록\n"
                  << "  /notify on|off                  호출 알림 설정\n"
                  << "  /away 사유, /back               자리 비움·복귀\n";
    if (all || section == "5")
        std::cout << "[5. 메시지 관리와 예약]\n"
                  << "  /edit 번호 내용, /delete 번호   본인 메시지 수정·삭제\n"
                  << "  /save 번호, /saved              개인 보관·목록\n"
                  << "  /unsave 번호                    보관 해제\n"
                  << "  /spoiler 내용, /reveal 번호     선택 공개 메시지\n"
                  << "  /later 10m 내용                 예약 메시지 등록\n"
                  << "  /later list, /later cancel 번호 목록·취소\n";
    if (all || section == "6")
        std::cout << "[6. 검색과 활동 요약]\n"
                  << "  /search 키워드                  본문 검색\n"
                  << "  /search user 닉네임             작성자 검색\n"
                  << "  /search recent 개수             최근 메시지 다시 보기\n"
                  << "  /recap                          협업 활동 현황 요약\n";
    std::cout << "[공통] /menu  /help  /clear  /quit\n"
              << "===========================================================\n"
              << RESET << std::flush;
}

/* 전체 명령어가 필요한 사용자는 /help로 여섯 개 메뉴를 한 번에 확인한다. */
void help() {
    menu("all");
}

/*
 * 서버가 붙인 메시지 종류를 화면에 그대로 노출하지 않고 색상으로 바꿔 보여준다.
 * 호출 메시지만 알림음을 내며, ANSI 색상을 지원하지 않아도 글 자체는 읽을 수 있다.
 * SELF 메시지는 전용 색상과 들여쓰기를 적용하되 별도의 '[나]' 문구는 추가하지 않는다.
 */
void display_line(const std::string& line) {
    const char* color = RESET;
    std::string text = line;
    std::string badge;
    bool bell = false;
    bool own_message = false;

    auto strip = [&](const std::string& prefix, const char* selected, const std::string& label) {
        color = selected; text = line.substr(prefix.size()); badge = label;
    };

    if (starts_with(line, "SELF ")) { strip("SELF ", BRIGHT_CYAN, ""); own_message = true; }
    else if (starts_with(line, "MENTION ")) { strip("MENTION ", CYAN, "[호출] "); bell = true; }
    else if (starts_with(line, "ERR ")) strip("ERR ", RED, "[오류] ");
    else if (starts_with(line, "SYS ")) strip("SYS ", YELLOW, "[안내] ");
    else if (starts_with(line, "NOTICE ")) strip("NOTICE ", YELLOW, "[공지] ");
    else if (starts_with(line, "WHISPER ")) strip("WHISPER ", MAGENTA, "[귓속말] ");
    else if (starts_with(line, "SENT ")) strip("SENT ", MAGENTA, "[귓속말 전송] ");
    else if (starts_with(line, "QUESTION ")) strip("QUESTION ", GREEN, "[질문] ");
    else if (starts_with(line, "REPLY ")) strip("REPLY ", CYAN, "[답장] ");
    else if (starts_with(line, "CHAT ")) strip("CHAT ", RESET, "");
    else if (starts_with(line, "POLL ")) strip("POLL ", BLUE, "");
    else if (starts_with(line, "ART ")) strip("ART ", MAGENTA, "");
    else if (starts_with(line, "USERS ")) strip("USERS ", CYAN, "");
    else if (starts_with(line, "QUESTIONS ")) strip("QUESTIONS ", GREEN, "");
    else if (starts_with(line, "SEARCH ")) strip("SEARCH ", CYAN, "");
    else if (starts_with(line, "RECAP ")) strip("RECAP ", BLUE, "");
    else if (starts_with(line, "FOCUS ")) strip("FOCUS ", GREEN, "[집중] ");
    else if (starts_with(line, "SAVED ")) strip("SAVED ", CYAN, "[보관함] ");
    else if (starts_with(line, "SPOILER ")) strip("SPOILER ", YELLOW, "[선택 공개] ");
    else if (starts_with(line, "REVEAL ")) strip("REVEAL ", MAGENTA, "[공개 내용] ");
    else if (starts_with(line, "POINT ")) strip("POINT ", GREEN, "[포인트] ");
    else if (starts_with(line, "RANK ")) strip("RANK ", GREEN, "");
    else if (starts_with(line, "BYE ")) strip("BYE ", GREEN, "[종료] ");

    if (bell) std::cout << '\a';
    if (own_message) std::cout << SELF_INDENT;
    std::cout << color << badge << text << RESET << std::endl;
}

/* 입력을 기다리는 동안에도 수신을 멈추지 않는 별도 스레드의 실행 함수이다. */
void* receive_loop(void* argument) {
    const int socket = *static_cast<int*>(argument);
    std::string buffer;
    char part[512];
    while (running.load()) {
        const ssize_t count = recv(socket, part, sizeof(part), 0);
        if (count > 0) {
            buffer.append(part, static_cast<std::size_t>(count));
            std::size_t pos;
            while ((pos = buffer.find('\n')) != std::string::npos) {
                std::string line = buffer.substr(0, pos);
                buffer.erase(0, pos + 1);
                if (!line.empty() && line.back() == '\r') line.pop_back();
                display_line(line);
            }
            if (buffer.size() > 8192) break;
        } else if (count < 0 && errno == EINTR) continue;
        else break;
    }
    running.store(false);
    return nullptr;
}

/*
 * 사용자가 입력한 짧고 기억하기 쉬운 명령어를 서버가 처리할 형태로 바꾼다.
 * /help는 서버 요청 없이 클라이언트가 즉시 보여 주며, 알 수 없는 명령은
 * 전송하지 않아 단순 오타가 공개 채팅으로 올라가는 일을 막는다.
 */
bool command_packet(const std::string& input, std::string& packet, bool& quit) {
    quit = false;
    if (input == "/quit") { packet = "CMD QUIT\n"; quit = true; }
    else if (input == "/who") packet = "CMD WHO\n";
    else if (input == "/help") { help(); return false; }
    else if (input == "/menu") { menu(""); return false; }
    else if (starts_with(input, "/menu ")) { menu(input.substr(6)); return false; }
    else if (input == "/clear") { std::cout << "\033[2J\033[H" << std::flush; return false; }
    else if (starts_with(input, "/w ")) packet = "CMD WHISPER " + input.substr(3) + "\n";
    else if (starts_with(input, "/art ")) packet = "CMD ART " + input.substr(5) + "\n";
    else if (input == "/poll result") packet = "CMD POLL RESULT\n";
    else if (input == "/poll close") packet = "CMD POLL CLOSE\n";
    else if (starts_with(input, "/poll ")) packet = "CMD POLL CREATE " + input.substr(6) + "\n";
    else if (starts_with(input, "/vote ")) packet = "CMD VOTE " + input.substr(6) + "\n";
    else if (starts_with(input, "/reply ")) packet = "CMD REPLY " + input.substr(7) + "\n";
    else if (input == "/notify on") packet = "CMD NOTIFY ON\n";
    else if (input == "/notify off") packet = "CMD NOTIFY OFF\n";
    else if (starts_with(input, "/away ")) packet = "CMD AWAY " + input.substr(6) + "\n";
    else if (input == "/back") packet = "CMD BACK\n";
    else if (input == "/mute list") packet = "CMD MUTE_LIST\n";
    else if (starts_with(input, "/mute ")) packet = "CMD MUTE " + input.substr(6) + "\n";
    else if (starts_with(input, "/unmute ")) packet = "CMD UNMUTE " + input.substr(8) + "\n";
    else if (input == "/notice") packet = "CMD NOTICE SHOW\n";
    else if (input == "/notice clear") packet = "CMD NOTICE CLEAR\n";
    else if (input == "/notice ack") packet = "CMD NOTICE ACK\n";
    else if (input == "/notice status") packet = "CMD NOTICE STATUS\n";
    else if (starts_with(input, "/notice ")) packet = "CMD NOTICE SET " + input.substr(8) + "\n";
    else if (input == "/focus off") packet = "CMD FOCUS STOP\n";
    else if (starts_with(input, "/focus ")) packet = "CMD FOCUS START " + input.substr(7) + "\n";
    else if (input == "/catchup") packet = "CMD CATCHUP\n";
    else if (input == "/later list") packet = "CMD LATER LIST\n";
    else if (starts_with(input, "/later cancel ")) packet = "CMD LATER CANCEL " + input.substr(14) + "\n";
    else if (starts_with(input, "/later ")) packet = "CMD LATER ADD " + input.substr(7) + "\n";
    else if (starts_with(input, "/edit ")) packet = "CMD EDIT " + input.substr(6) + "\n";
    else if (starts_with(input, "/delete ")) packet = "CMD DELETE " + input.substr(8) + "\n";
    else if (starts_with(input, "/save ")) packet = "CMD SAVE " + input.substr(6) + "\n";
    else if (input == "/saved") packet = "CMD SAVED\n";
    else if (starts_with(input, "/unsave ")) packet = "CMD UNSAVE " + input.substr(8) + "\n";
    else if (starts_with(input, "/spoiler ")) packet = "CMD SPOILER " + input.substr(9) + "\n";
    else if (starts_with(input, "/reveal ")) packet = "CMD REVEAL " + input.substr(8) + "\n";
    else if (starts_with(input, "/search ")) packet = "CMD SEARCH " + input.substr(8) + "\n";
    else if (input == "/recap") packet = "CMD RECAP\n";
    else if (input == "/questions") packet = "CMD QUESTIONS OPEN\n";
    else if (input == "/questions all") packet = "CMD QUESTIONS ALL\n";
    else if (starts_with(input, "/question ")) packet = "CMD QUESTION_DETAIL " + input.substr(10) + "\n";
    else if (starts_with(input, "/anonq ")) packet = "CMD ANON_QUESTION " + input.substr(7) + "\n";
    else if (starts_with(input, "/q ")) packet = "CMD QUESTION " + input.substr(3) + "\n";
    else if (starts_with(input, "/praise ")) packet = "CMD PRAISE " + input.substr(8) + "\n";
    else if (input == "/points") packet = "CMD POINTS\n";
    else if (input == "/rank") packet = "CMD RANK\n";
    else if (!input.empty() && input[0] == '/') {
        std::cerr << RED << "알 수 없는 명령어입니다. /help를 입력하세요." << RESET << std::endl;
        return false;
    } else packet = "MSG " + input + "\n";
    return true;
}

void fatal(const char* message) { std::perror(message); std::exit(EXIT_FAILURE); }

}  // namespace

int main(int argc, char* argv[]) {
    if (argc != 3) {
        std::cerr << "사용법: " << argv[0] << " <server-ip> <port>\n";
        return EXIT_FAILURE;
    }
    char* end = nullptr; const long port = std::strtol(argv[2], &end, 10);
    if (*argv[2] == '\0' || *end != '\0' || port < 1 || port > 65535) {
        std::cerr << "포트 번호는 1~65535 범위여야 합니다.\n"; return EXIT_FAILURE;
    }
    signal(SIGPIPE, SIG_IGN);
    int server = socket(AF_INET, SOCK_STREAM, 0); if (server < 0) fatal("socket");
    sockaddr_in address{}; address.sin_family = AF_INET;
    address.sin_port = htons(static_cast<unsigned short>(port));
    if (inet_pton(AF_INET, argv[1], &address.sin_addr) != 1) {
        std::cerr << "올바른 IPv4 주소를 입력하세요. 예: 127.0.0.1\n"; close(server); return EXIT_FAILURE;
    }
    std::cout << "서버에 연결하는 중...\n";
    if (connect(server, reinterpret_cast<sockaddr*>(&address), sizeof(address)) < 0) {
        close(server); fatal("connect");
    }
    std::string nickname; std::cout << "사용할 닉네임(2~20자, 공백 없음): ";
    if (!std::getline(std::cin, nickname) || !send_all(server, "NICK " + nickname + "\n")) {
        std::cerr << "닉네임을 전송하지 못했습니다.\n"; close(server); return EXIT_FAILURE;
    }
    std::string result;
    if (!registration_result(server, result)) { std::cerr << "서버가 연결을 종료했습니다.\n";close(server);return EXIT_FAILURE; }
    if (!starts_with(result, "OK NICK ")) { display_line(result);close(server);return EXIT_FAILURE; }
    const std::string accepted_nickname = result.substr(8);
    std::cout << GREEN << accepted_nickname << " 닉네임으로 접속했습니다." << RESET << std::endl;
    welcome(accepted_nickname);

    /* 입력 중에도 메시지를 받도록 수신 작업을 별도 스레드에서 계속한다. */
    pthread_t receiver;
    if (pthread_create(&receiver, nullptr, receive_loop, &server) != 0) {
        std::cerr << "수신 스레드를 만들지 못했습니다.\n";close(server);return EXIT_FAILURE;
    }
    std::string input;
    while (running.load() && std::getline(std::cin, input)) {
        erase_entered_line();
        if (!running.load()) break;
        if (input.empty()) continue;
        if (input.size() > MAX_INPUT) {
            std::cerr << RED << "입력은 " << MAX_INPUT << "바이트 이하여야 합니다." << RESET << std::endl;
            continue;
        }
        std::string packet; bool quit = false;
        if (!command_packet(input, packet, quit)) continue;
        if (!send_all(server, packet)) { std::cerr << RED << "메시지를 전송하지 못했습니다." << RESET << std::endl;break; }
        if (quit) break;
    }
    shutdown(server, SHUT_WR); pthread_join(receiver, nullptr); close(server);
    std::cout << GREEN << "클라이언트를 종료했습니다." << RESET << std::endl;
    return EXIT_SUCCESS;
}
