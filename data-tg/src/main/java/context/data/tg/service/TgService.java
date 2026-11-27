package context.data.tg.service;

import context.data.tg.config.TgConfig;
import it.tdlight.client.APIToken;
import it.tdlight.client.AuthenticationSupplier;
import it.tdlight.client.SimpleAuthenticationSupplier;
import it.tdlight.client.SimpleTelegramClient;
import it.tdlight.client.SimpleTelegramClientBuilder;
import it.tdlight.client.SimpleTelegramClientFactory;
import it.tdlight.client.TDLibSettings;
import it.tdlight.jni.TdApi;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.concurrent.ExecutionException;

@Slf4j
@Service
@RequiredArgsConstructor
public class TgService {

    private final TgConfig config;
    private SimpleTelegramClientFactory clientFactory;
    private SimpleTelegramClient client;
    private long adminId;

    @PostConstruct
    public void init() {
        this.adminId = config.getAdminId();

        try {
            this.clientFactory = new SimpleTelegramClientFactory();

            // Obtain the API token
            //
            // var apiToken = new APIToken(your-api-id-here, "your-api-hash-here");
            //
            APIToken apiToken = APIToken.example();

            // Configure the client
            TDLibSettings settings = TDLibSettings.create(apiToken);

            // Configure the session directory.
            // After you authenticate into a session, the authentication will be skipped from the next restart!
            // If you want to ensure to match the authentication supplier user/bot with your session user/bot,
            //   you can name your session directory after your user id, for example: "tdlib-session-id12345"
            Path sessionPath = Paths.get("example-tdlight-session");
            settings.setDatabaseDirectoryPath(sessionPath.resolve("data"));
            settings.setDownloadedFilesDirectoryPath(sessionPath.resolve("downloads"));

            // Prepare a new client builder
            SimpleTelegramClientBuilder clientBuilder = clientFactory.builder(settings);

            // Configure the authentication info
            // Replace with AuthenticationSupplier.consoleLogin(), or .user(xxx), or .bot(xxx);
            SimpleAuthenticationSupplier<?> authenticationData = AuthenticationSupplier.testUser(7381);
            // This is an example, remove this line to use the real telegram datacenters!
            settings.setUseTestDatacenter(true);

            // Build the client
            this.client = clientBuilder.build(authenticationData);

            //User me = client.getMe();
        } catch (Exception e) {
            log.error("tdlight initialization exception", e);
        }
    }

    private void loadChats() {
        TdApi.LoadChats loadChatsQuery = new TdApi.LoadChats(new TdApi.ChatListMain(), 100);
        //telegramClient.sendWithCallback(loadChatsQuery, this::loadChatsHandler);
    }

    public void loadChatsHandler(TdApi.Ok object, TdApi.Error error) {
        // https://core.telegram.org/tdlib/docs/classtd_1_1td__api_1_1load_chats.html
        // Returns a 404 error if all chats have been loaded.
        if (error == null) {
            TdApi.LoadChats loadChatsQuery = new TdApi.LoadChats(new TdApi.ChatListMain(), 100);
            //telegramClient.sendWithCallback(loadChatsQuery, this::loadChatsHandler);
        } else {
            log.info("Chats loaded.");
        }
    }

    @Scheduled(fixedDelay = 1000)
    private void handleMessages() {
        try {
            for (int i = 0; i < 100; i++) {
                TdApi.Message message = null;//messages.pollFirst();
                if (message == null) {
                    break;
                }
                TdApi.MessageContent content = message.content;
                if (content instanceof TdApi.MessageText) {
                    TdApi.MessageText mt = (TdApi.MessageText) content;
                    TdApi.Chat chat = client.send(new TdApi.GetChat(message.chatId)).get();
                    log.info("Incoming text message:\n[\n\ttitle: {},\n\tmessage: {}\n]", chat.title, mt.text.text);
                }
            }
        } catch (InterruptedException | ExecutionException e) {
            log.error("tdlight execution exception", e);
        }
    }

    @PreDestroy
    public void destroy() {
        try {
            client.close();
            clientFactory.close();
        } catch (Exception e) {
            log.error("tdlight close exception", e);
        }
    }
}
