package io.github.cevin.jqueue.example;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertTrue;

@SpringBootTest(classes = SpringBootExampleApplication.class)
class ExampleSmokeTest {

    @Autowired
    private CountDownLatch exampleDoneLatch;

    @Test
    void springBootExampleProcessesBothMemoryAndDatabaseJobs() throws Exception {
        assertTrue(exampleDoneLatch.await(5, TimeUnit.SECONDS));
    }

    @Test
    void pureJavaExampleRunsCleanly() throws Exception {
        PureJavaExample.main(new String[0]);
    }
}
