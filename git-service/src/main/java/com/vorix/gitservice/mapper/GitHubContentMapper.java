package com.vorix.gitservice.mapper;

import com.vorix.gitservice.domain.model.repository.RepositoryFile;
import com.vorix.gitservice.dto.github.content.GitHubContentResponse;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.Base64;

@Component
public class GitHubContentMapper {

    public RepositoryFile toDomain(GitHubContentResponse response) {
        return new RepositoryFile(
                response.path(),
                decode(response.content(), response.encoding()),
                response.sha()
        );
    }

    public String decode(String content, String encoding) {
        if (content == null) {
            return "";
        }
        if (!"base64".equalsIgnoreCase(encoding)) {
            return content;
        }
        return new String(Base64.getMimeDecoder().decode(content), StandardCharsets.UTF_8);
    }
}
